"""Private channel image reference syntax shared by storage and adapters."""
from __future__ import annotations

import re

QQ_IMAGE_REF = re.compile(r"qqimg:([0-9a-f]{32}):(i[1-9][0-9]{0,18})\Z")


def is_ref(value: object) -> bool:
    return isinstance(value, str) and QQ_IMAGE_REF.fullmatch(value) is not None


def display_ref(value: str) -> str:
    match = QQ_IMAGE_REF.fullmatch(value)
    return match[2] if match else value
