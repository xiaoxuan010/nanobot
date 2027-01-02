from __future__ import annotations

import re
from collections.abc import Sequence
from hashlib import sha256
from typing import Any, NotRequired, TypedDict, cast

from nanobot.config.paths import get_data_dir
from nanobot.providers.image_input import REPLAYED_IMAGE_META
from nanobot.session.message_content import IMAGE_ATTACHMENT_TYPE
from nanobot.utils.atomic_file import atomic_write_text, io_path, read_atomic_bytes
from nanobot.utils.helpers import image_path_in_text, image_placeholder_text

_IMAGE_ID = re.compile(r"[0-9a-f]{64}")
IMAGE_UNAVAILABLE = "[Previous image unavailable]"


class ImageAttachment(TypedDict):
    type: str
    id: str
    path: NotRequired[str]
    _meta: NotRequired[dict[str, int]]


def image_source_block(path: str) -> dict[str, Any]:
    return {"type": "text", "text": image_placeholder_text(path), "_meta": {"image_source": True}}


def _media_index(block: dict[str, object]) -> int | None:
    meta = block.get("_meta")
    index = cast(dict[str, object], meta).get("media_index") if isinstance(meta, dict) else None
    return index if isinstance(index, int) else None


def persist_user_image_blocks(content: Sequence[object], *, store_images: bool = True, media: Sequence[str] = ()) -> list[object]:
    from nanobot.utils.image_refs import is_ref

    stored: list[object] = []
    for value in content:
        block = cast(dict[str, object], value) if isinstance(value, dict) else {}
        if block.get("_meta") == {"image_source": True}:
            continue
        image = block.get("image_url") if store_images else None
        url = cast(dict[str, object], image).get("url") if isinstance(image, dict) else None
        if block.get("type") != "image_url" or not isinstance(url, str) or not url.startswith("data:image/"):
            stored.append(cast(object, value))
            continue
        meta = cast(dict[str, Any], block.get("_meta") or {})
        if is_ref(source := meta.get("path")):
            stored.append({"type": IMAGE_ATTACHMENT_TYPE, "id": source, "path": source})
            continue
        image_id = sha256(url.encode("ascii")).hexdigest()
        directory = io_path(get_data_dir() / "session-images")
        path = directory / image_id
        if not path.is_file():
            directory.mkdir(mode=0o700, exist_ok=True)
            atomic_write_text(path, url)
        ref: ImageAttachment = {"type": IMAGE_ATTACHMENT_TYPE, "id": image_id}
        meta = block.get("_meta")
        index = _media_index(block)
        if isinstance(meta, dict) and isinstance(source := cast(dict[str, object], meta).get("path"), str):
            # Inline group images may not have a corresponding entry in message.media.
            # Ordinary attachments already have this path in media; avoid duplicating it.
            if index is None or not 0 <= index < len(media) or media[index] != source:
                ref["path"] = source
        if index is not None:
            ref["_meta"] = {"media_index": index}
        stored.append(ref)
    return stored


def replay_user_image_blocks(
    content: Sequence[object], media: Sequence[str] = (), *,
    image_cache: dict[str, str] | None = None,
) -> list[object]:
    replay: list[object] = []
    position = 0
    for value in content:
        block = cast(dict[str, object], value) if isinstance(value, dict) else {}
        if block.get("type") not in (IMAGE_ATTACHMENT_TYPE, "image_url"):
            replay.append(cast(object, value))
            continue
        index = _media_index(block)
        if index is None:
            index = position
        position += 1
        if block.get("type") == IMAGE_ATTACHMENT_TYPE:
            image_id = block.get("id")
            url = image_cache.get(image_id) if image_cache is not None and isinstance(image_id, str) else None
            if url is None:
                url = _load_image(image_id)
                if url is not None and image_cache is not None and isinstance(image_id, str):
                    image_cache[image_id] = url
            if url is None:
                replay.append({"type": "text", "text": IMAGE_UNAVAILABLE})
                continue
            source = block.get("path")
            block = {"type": "image_url", "image_url": {"url": url}}
        else:
            source = None
        saved_meta = block.get("_meta")
        meta = dict(cast(dict[str, object], saved_meta)) if isinstance(saved_meta, dict) else {}
        path = source or meta.get("path") or (media[index] if 0 <= index < len(media) else None)
        if isinstance(path, str) and path:
            meta["path"] = path
            text_blocks = (cast(dict[str, object], b) for b in content if isinstance(b, dict))
            if media and not any(b.get("type") == "text" and image_path_in_text(path, str(b.get("text", ""))) for b in text_blocks):
                replay.append(image_source_block(path))
        meta[REPLAYED_IMAGE_META] = True
        replay.append({**block, "_meta": meta})
    return replay


def recover_misclassified_qq_images(content: str, metadata: object) -> tuple[str, list[str]]:
    """Recover the short-lived release's attachment breadcrumbs without rewriting history."""
    from nanobot.utils.image_refs import is_ref

    if "[Attachment: qqimg:" not in content or not isinstance(metadata, dict):
        return content, []
    # Only trust exact private image references present in our channel metadata.
    # User-supplied strings must never be interpreted as attachment references.
    known: set[str] = set()

    def scan(value: object) -> None:
        if isinstance(value, str) and is_ref(value):
            known.add(value)
        elif isinstance(value, dict):
            for child in cast(dict[str, object], value).values():
                scan(child)
        elif isinstance(value, list):
            for child in cast(list[object], value):
                scan(child)

    observations = cast(dict[str, object], metadata)
    for key in ("napcat_observation", "qq_message"):
        scan(observations.get(key))
    recovered: list[str] = []
    lines = content.splitlines(keepends=True)
    # The affected release appended one exact breadcrumb per image at the
    # end. Do not alter a quoted marker or one embedded in message text.
    while lines:
        line = lines[-1].strip()
        if not line.startswith("[Attachment: ") or not line.endswith("]"):
            break
        ref = line[len("[Attachment: "):-1]
        if ref not in known:
            break
        recovered.append(ref)
        lines.pop()
    if not recovered:
        return content, []
    return "".join(lines).rstrip(), list(reversed(recovered))


def _load_image(image_id: object) -> str | None:
    from nanobot.channels.qq.images import data_url
    from nanobot.utils.image_refs import is_ref

    if isinstance(image_id, str) and is_ref(image_id):
        return data_url(image_id)
    if not isinstance(image_id, str) or not _IMAGE_ID.fullmatch(image_id):
        return None
    try:
        path = io_path(get_data_dir() / "session-images" / image_id)
        if not path.is_file():
            return None
        data = read_atomic_bytes(path)
        if data.startswith(b"data:image/") and sha256(data).hexdigest() == image_id:
            return data.decode("ascii")
    except (OSError, UnicodeError):
        pass
    return None
