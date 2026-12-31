from __future__ import annotations

import asyncio
import time
import weakref
from collections import deque
from collections.abc import AsyncGenerator, Awaitable, Callable, Iterator, Mapping
from contextlib import asynccontextmanager

from nanobot.bus.events import InboundMessage
from nanobot.bus.queue import TimestampedQueue
from nanobot.runtime_admission import RuntimeAdmission
from nanobot.utils.cancellation import shield_and_drain


class SessionInbox(TimestampedQueue[InboundMessage]):
    """Runner injection sees only the input FIFO; the worker also drains idle-only turns."""

    def __init__(self, maxsize: int = 0, *, track_age: bool = False) -> None:
        super().__init__(maxsize, track_age=track_age)
        self._deferred: deque[tuple[InboundMessage, float]] = deque()

    @property
    def deferred(self) -> tuple[InboundMessage, ...]:
        return tuple(message for message, _ in self._deferred)

    @property
    def deferred_count(self) -> int:
        return len(self._deferred)

    @property
    def oldest_enqueued_at(self) -> float:
        pending_age = super().oldest_enqueued_at
        deferred_age = self._deferred[0][1] if self._deferred else 0.0
        return min(pending_age, deferred_age) if pending_age and deferred_age else pending_age or deferred_age

    def defer(self, msg: InboundMessage) -> None:
        self._deferred.append((msg, time.time() if self._track_age else 0.0))

    def next_turn(self) -> InboundMessage | None:
        if not self.empty():
            return self.get_nowait()
        return self._deferred.popleft()[0] if self._deferred else None

    def drain(self) -> Iterator[InboundMessage]:
        """Only for a detached inbox that can no longer accept work."""
        while (msg := self.next_turn()) is not None:
            yield msg


class SessionExecutionClosedError(RuntimeError):
    pass


class SessionInboxes(Mapping[str, SessionInbox]):
    def __init__(
        self, admission: RuntimeAdmission,
        session_lock: Callable[[str], asyncio.Lock], start_worker: Callable[[str, SessionInbox], None],
        prepare_followup: Callable[[InboundMessage], Awaitable[InboundMessage]],
        *, track_age: bool = False,
    ) -> None:
        self._admission = admission
        self._track_age = track_age
        self._session_lock = session_lock
        self._start_worker = start_worker
        self._prepare_followup = prepare_followup
        self._active: dict[str, SessionInbox] = {}
        self._controls: dict[str, dict[asyncio.Event, tuple[asyncio.Task[object] | None, bool]]] = {}
        self._closed = False
        self._admission_locks: weakref.WeakValueDictionary[str, asyncio.Lock] = weakref.WeakValueDictionary()

    def _admission_lock(self, key: str) -> asyncio.Lock:
        lock = self._admission_locks.get(key)
        if lock is None:
            lock = self._admission_locks[key] = asyncio.Lock()
        return lock

    def _put(self, message: InboundMessage) -> None:
        key = message.session_key
        if (inbox := self.get(key)) is None:
            inbox = self._active[key] = SessionInbox(track_age=self._track_age)
            inbox.put_nowait(message)
            self._start_worker(key, inbox)
        else:
            inbox.put_nowait(message)

    async def enqueue(self, message: InboundMessage) -> None:
        key = message.session_key
        async with self._admission_lock(key):
            self.check_admission()
            with self._admission.activity():
                if key in self:
                    message = await self._prepare_followup(message)
                self._put(message)

    async def enqueue_if_idle(self, message: InboundMessage, prepare: Callable[[], Awaitable[bool]]) -> bool:
        key = message.session_key
        async with self._admission_lock(key):
            self.check_admission()
            with self._admission.activity():
                lock = self._session_lock(key)
                if key in self or key in self._controls or lock.locked():
                    return False
                async with lock:
                    await shield_and_drain(self._prepare_and_put(message, prepare))
                    return True

    async def _prepare_and_put(self, message: InboundMessage, prepare: Callable[[], Awaitable[bool]]) -> None:
        if await prepare():
            self._put(message)

    def __getitem__(self, key: str) -> SessionInbox:
        return self._active[key]

    def __iter__(self) -> Iterator[str]:
        return iter(self._active)

    def __len__(self) -> int:
        return len(self._active)

    async def close_admission(self) -> None:
        self._closed = True
        for lock in list(self._admission_locks.values()):
            async with lock:
                pass

    def check_admission(self) -> None:
        if self._closed:
            raise SessionExecutionClosedError("Session execution is closing")

    def detach(self, key: str, inbox: SessionInbox) -> None:
        if self.get(key) is inbox:
            del self._active[key]

    @asynccontextmanager
    async def controlling(self, key: str, *, discard: bool = False) -> AsyncGenerator[None]:
        self.check_admission()
        finished = asyncio.Event()
        controls = self._controls.setdefault(key, {})
        controls[finished] = (asyncio.current_task(), discard)
        try:
            async with self._admission_lock(key):
                pass
            yield
        finally:
            del controls[finished]
            if not controls:
                del self._controls[key]
            finished.set()

    def is_discarding(self, key: str) -> bool:
        return any(discard for _, discard in self._controls.get(key, {}).values())

    async def wait_for_controls(self, key: str | None = None) -> None:
        current = asyncio.current_task()
        while True:
            groups = self._controls.values() if key is None else (self._controls.get(key, {}),)
            pending = next((
                event for group in groups for event, (owner, _) in group.items()
                if owner is not current
            ), None)
            if pending is None:
                return
            await pending.wait()
