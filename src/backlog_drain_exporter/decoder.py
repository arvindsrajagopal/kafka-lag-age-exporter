"""__consumer_offsets key/value decoding (pure): offset-commit keys and value versions 0-4."""

from __future__ import annotations

from dataclasses import dataclass

OFFSET_COMMIT_KEY_TYPES = (0, 1)
_GROUP_METADATA_KEY_TYPE = 2
_GROUP_STATE_KEY_TYPES = range(3, 24)


@dataclass(frozen=True)
class OffsetCommitKey:
    """Decoded body of a key type 0 (legacy) or 1 (current) offset-commit record."""

    group: str
    topic: str
    partition: int


@dataclass(frozen=True)
class SkippedKey:
    """A key type that is intentionally not decoded further; `reason` is the skip metric label."""

    reason: str


@dataclass(frozen=True)
class KeyDecodeError:
    """The key dispatched to offset-commit decoding but its body was truncated or malformed."""


DecodedKey = OffsetCommitKey | SkippedKey | KeyDecodeError


def decode_key(data: bytes) -> DecodedKey:
    """Dispatch a raw __consumer_offsets key by its leading int16 type."""
    if len(data) < 2:
        return KeyDecodeError()
    key_type = int.from_bytes(data[:2], "big", signed=True)
    if key_type in OFFSET_COMMIT_KEY_TYPES:
        return _decode_offset_commit_body(data[2:])
    if key_type == _GROUP_METADATA_KEY_TYPE:
        return SkippedKey(reason="group_metadata")
    if key_type in _GROUP_STATE_KEY_TYPES:
        return SkippedKey(reason="group_state")
    return SkippedKey(reason="unknown_key_type")


def _decode_offset_commit_body(body: bytes) -> OffsetCommitKey | KeyDecodeError:
    group, offset = _read_string(body, 0)
    if group is None:
        return KeyDecodeError()
    topic, offset = _read_string(body, offset)
    if topic is None:
        return KeyDecodeError()
    if len(body) < offset + 4:
        return KeyDecodeError()
    partition = int.from_bytes(body[offset : offset + 4], "big", signed=True)
    return OffsetCommitKey(group=group, topic=topic, partition=partition)


@dataclass(frozen=True)
class OffsetCommitValue:
    """Decoded offset-commit value. Only `offset` is kept; other fields are only validated."""

    offset: int


@dataclass(frozen=True)
class ValueDecodeError:
    """The value's leading version, or its body, was unsupported, truncated, or malformed."""


@dataclass(frozen=True)
class Tombstone:
    """A null offset-commit value: delete the key immediately, never treat as offset 0."""


DecodedValue = OffsetCommitValue | Tombstone | ValueDecodeError

_VALUE_LAYOUTS = {
    # value version -> (has_leader_epoch, has_expire_timestamp)
    0: (False, False),
    1: (False, True),
    2: (False, False),
    3: (True, False),
}

_VARINT_MAX_BYTES = 5  # unsigned 32-bit varint: at most 5 base-128 groups


def decode_value(data: bytes | None) -> DecodedValue:
    """Decode an offset-commit value (versions 0-4); `None` is a tombstone."""
    if data is None:
        return Tombstone()
    if len(data) < 2:
        return ValueDecodeError()
    version = int.from_bytes(data[:2], "big", signed=True)
    if version == 4:
        return _decode_value_v4_body(data[2:])
    layout = _VALUE_LAYOUTS.get(version)
    if layout is None:
        return ValueDecodeError()
    has_leader_epoch, has_expire_timestamp = layout
    return _decode_value_body(data[2:], has_leader_epoch, has_expire_timestamp)


def _decode_value_v4_body(body: bytes) -> OffsetCommitValue | ValueDecodeError:
    """Flexible-version body: fixed ints, compact-string metadata, then tagged fields."""
    if len(body) < 8:
        return ValueDecodeError()
    offset = int.from_bytes(body[:8], "big", signed=True)
    pos = 8
    if len(body) < pos + 4:
        return ValueDecodeError()
    pos += 4
    metadata, pos = _read_compact_string(body, pos)
    if metadata is None:
        return ValueDecodeError()
    if len(body) < pos + 8:
        return ValueDecodeError()
    pos += 8
    if _skip_tagged_fields(body, pos) is None:
        return ValueDecodeError()
    return OffsetCommitValue(offset=offset)


def _decode_value_body(
    body: bytes, has_leader_epoch: bool, has_expire_timestamp: bool
) -> OffsetCommitValue | ValueDecodeError:
    if len(body) < 8:
        return ValueDecodeError()
    offset = int.from_bytes(body[:8], "big", signed=True)
    pos = 8
    if has_leader_epoch:
        if len(body) < pos + 4:
            return ValueDecodeError()
        pos += 4
    metadata, pos = _read_string(body, pos)
    if metadata is None:
        return ValueDecodeError()
    if len(body) < pos + 8:
        return ValueDecodeError()
    pos += 8
    if has_expire_timestamp:
        if len(body) < pos + 8:
            return ValueDecodeError()
        pos += 8
    return OffsetCommitValue(offset=offset)


def _read_string(body: bytes, offset: int) -> tuple[str | None, int]:
    """Read a Kafka int16-length-prefixed string at `offset`; `None` on truncation."""
    if len(body) < offset + 2:
        return None, offset
    length = int.from_bytes(body[offset : offset + 2], "big", signed=True)
    offset += 2
    if length < 0:
        return None, offset
    return _read_str_body(body, offset, length)


def _read_str_body(body: bytes, offset: int, length: int) -> tuple[str | None, int]:
    """Read `length` UTF-8 bytes at `offset`; `None` on truncation or invalid UTF-8."""
    if len(body) < offset + length:
        return None, offset
    try:
        return body[offset : offset + length].decode("utf-8"), offset + length
    except UnicodeDecodeError:
        return None, offset


def _read_unsigned_varint(body: bytes, offset: int) -> tuple[int | None, int]:
    """Read a Kafka unsigned varint at `offset`; `None` on truncation or an over-long encoding."""
    value = 0
    for i in range(_VARINT_MAX_BYTES):
        if len(body) < offset + 1:
            return None, offset
        byte = body[offset]
        offset += 1
        value |= (byte & 0x7F) << (7 * i)
        if not byte & 0x80:
            return value, offset
    return None, offset


def _read_compact_string(body: bytes, offset: int) -> tuple[str | None, int]:
    """Read a flexible-version compact string (unsigned-varint length + 1) at `offset`."""
    length_plus_one, offset = _read_unsigned_varint(body, offset)
    if not length_plus_one:
        return None, offset
    return _read_str_body(body, offset, length_plus_one - 1)


def _skip_tagged_fields(body: bytes, offset: int) -> int | None:
    """Skip a flexible-version tagged-field section; unknown tags are skipped by length."""
    count, offset = _read_unsigned_varint(body, offset)
    if count is None:
        return None
    for _ in range(count):
        _tag, offset = _read_unsigned_varint(body, offset)
        if _tag is None:
            return None
        size, offset = _read_unsigned_varint(body, offset)
        if size is None or len(body) < offset + size:
            return None
        offset += size
    return offset
