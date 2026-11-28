from __future__ import annotations

import hashlib
import random


def derive_child_rng(root_seed: int, *scope_parts: str | int) -> random.Random:
    material = ":".join([str(root_seed), *(str(part) for part in scope_parts)]).encode("utf-8")
    digest = hashlib.sha256(material).digest()
    child_seed = int.from_bytes(digest[:8], byteorder="big", signed=False)
    return random.Random(child_seed)
