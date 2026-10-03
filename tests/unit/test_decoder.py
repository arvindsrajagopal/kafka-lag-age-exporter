"""Key type dispatch and offset-commit value decoding tests."""

from __future__ import annotations

from pathlib import Path

import pytest

from backlog_drain_exporter.decoder import (
    KeyDecodeError,
    OffsetCommitKey,
    OffsetCommitValue,
    SkippedKey,
    Tombstone,
    ValueDecodeError,
    decode_key,
    decode_value,
)

FIXTURES_ROOT = Path(__file__).resolve().parents[1] / "fixtures" / "records"
PROFILES = ("cp79", "cp80", "cp83")


def _fixture_key(profile: str, scenario: str) -> bytes:
    return (FIXTURES_ROOT / profile / f"{scenario}.key.bin").read_bytes()


def _fixture_value(profile: str, scenario: str) -> bytes:
    return (FIXTURES_ROOT / profile / f"{scenario}.value.bin").read_bytes()


def _key_bytes(key_type: int, group: str, topic: str, partition: int) -> bytes:
    group_b = group.encode("utf-8")
    topic_b = topic.encode("utf-8")
    return (
        key_type.to_bytes(2, "big", signed=True)
        + len(group_b).to_bytes(2, "big", signed=True)
        + group_b
        + len(topic_b).to_bytes(2, "big", signed=True)
        + topic_b
        + partition.to_bytes(4, "big", signed=True)
    )


@pytest.mark.parametrize("profile", PROFILES)
def test_classic_commit_fixture_decodes(profile: str) -> None:
    result = decode_key(_fixture_key(profile, "classic_commit"))
    assert isinstance(result, OffsetCommitKey)
    assert result.group.startswith("fixture-classic-")
    assert result.topic.startswith("fixture-topic-")
    assert result.partition == 0


@pytest.mark.parametrize("profile", PROFILES)
def test_transactional_commit_fixture_decodes(profile: str) -> None:
    result = decode_key(_fixture_key(profile, "transactional_commit"))
    assert isinstance(result, OffsetCommitKey)
    assert result.group.startswith("fixture-txn-")
    assert result.topic.startswith("fixture-topic-")
    assert result.partition == 0


@pytest.mark.parametrize("profile", PROFILES)
def test_tombstone_fixture_key_decodes(profile: str) -> None:
    result = decode_key(_fixture_key(profile, "tombstone"))
    assert isinstance(result, OffsetCommitKey)
    assert result.group.startswith("fixture-classic-")


@pytest.mark.parametrize("profile", ("cp80", "cp83"))
def test_kip848_commit_fixture_decodes(profile: str) -> None:
    result = decode_key(_fixture_key(profile, "kip848_commit"))
    assert isinstance(result, OffsetCommitKey)
    assert result.group.startswith("fixture-kip848-")


@pytest.mark.parametrize("key_type", (0, 1))
def test_offset_commit_key_types_decode(key_type: int) -> None:
    result = decode_key(_key_bytes(key_type, "g", "t", 7))
    assert result == OffsetCommitKey(group="g", topic="t", partition=7)


def test_negative_partition_decodes() -> None:
    result = decode_key(_key_bytes(0, "g", "t", -1))
    assert result == OffsetCommitKey(group="g", topic="t", partition=-1)


def test_group_metadata_key_type_is_skipped() -> None:
    result = decode_key((2).to_bytes(2, "big", signed=True) + b"whatever")
    assert result == SkippedKey(reason="group_metadata")


@pytest.mark.parametrize("key_type", range(3, 24))
def test_group_state_key_types_are_skipped(key_type: int) -> None:
    result = decode_key(key_type.to_bytes(2, "big", signed=True) + b"whatever")
    assert result == SkippedKey(reason="group_state")


@pytest.mark.parametrize("key_type", (-1, -32768, 24, 100, 32767))
def test_unknown_key_types_are_skipped(key_type: int) -> None:
    result = decode_key(key_type.to_bytes(2, "big", signed=True) + b"whatever")
    assert result == SkippedKey(reason="unknown_key_type")


def test_empty_key_is_decode_error() -> None:
    assert decode_key(b"") == KeyDecodeError()


def test_single_byte_key_is_decode_error() -> None:
    assert decode_key(b"\x00") == KeyDecodeError()


def test_truncated_group_length_prefix_is_decode_error() -> None:
    assert decode_key((0).to_bytes(2, "big", signed=True) + b"\x00") == KeyDecodeError()


def test_truncated_group_body_is_decode_error() -> None:
    key = (0).to_bytes(2, "big", signed=True) + (10).to_bytes(2, "big", signed=True) + b"short"
    assert decode_key(key) == KeyDecodeError()


def test_missing_topic_after_group_is_decode_error() -> None:
    group_b = b"g"
    key = (
        (0).to_bytes(2, "big", signed=True) + len(group_b).to_bytes(2, "big", signed=True) + group_b
    )
    assert decode_key(key) == KeyDecodeError()


def test_truncated_topic_body_is_decode_error() -> None:
    group_b = b"g"
    key = (
        (0).to_bytes(2, "big", signed=True)
        + len(group_b).to_bytes(2, "big", signed=True)
        + group_b
        + (10).to_bytes(2, "big", signed=True)
        + b"short"
    )
    assert decode_key(key) == KeyDecodeError()


def test_truncated_partition_is_decode_error() -> None:
    group_b = b"g"
    topic_b = b"t"
    key = (
        (0).to_bytes(2, "big", signed=True)
        + len(group_b).to_bytes(2, "big", signed=True)
        + group_b
        + len(topic_b).to_bytes(2, "big", signed=True)
        + topic_b
        + b"\x00\x00"
    )
    assert decode_key(key) == KeyDecodeError()


def test_negative_string_length_is_decode_error() -> None:
    key = (0).to_bytes(2, "big", signed=True) + (-1).to_bytes(2, "big", signed=True)
    assert decode_key(key) == KeyDecodeError()


def test_invalid_utf8_string_is_decode_error() -> None:
    bad = b"\xff\xfe"
    key = (0).to_bytes(2, "big", signed=True) + len(bad).to_bytes(2, "big", signed=True) + bad
    assert decode_key(key) == KeyDecodeError()


def _value_bytes(
    version: int,
    offset: int = 42,
    leader_epoch: int = 5,
    metadata: str = "m",
    commit_timestamp: int = 1_000,
    expire_timestamp: int = 2_000,
) -> bytes:
    """Craft a well-formed offset-commit value for the given version."""
    metadata_b = metadata.encode("utf-8")
    body = version.to_bytes(2, "big", signed=True) + offset.to_bytes(8, "big", signed=True)
    if version == 3:
        body += leader_epoch.to_bytes(4, "big", signed=True)
    body += len(metadata_b).to_bytes(2, "big", signed=True) + metadata_b
    body += commit_timestamp.to_bytes(8, "big", signed=True)
    if version == 1:
        body += expire_timestamp.to_bytes(8, "big", signed=True)
    return body


@pytest.mark.parametrize("version", (0, 1, 2, 3))
def test_value_version_decodes_offset(version: int) -> None:
    result = decode_value(_value_bytes(version, offset=42))
    assert result == OffsetCommitValue(offset=42)


@pytest.mark.parametrize("version", (0, 1, 2, 3))
def test_value_negative_offset_decodes(version: int) -> None:
    result = decode_value(_value_bytes(version, offset=-1))
    assert result == OffsetCommitValue(offset=-1)


@pytest.mark.parametrize("version", (-1, -32768, 5, 32767))
def test_unsupported_value_version_is_decode_error(version: int) -> None:
    body = version.to_bytes(2, "big", signed=True) + b"\x00" * 20
    assert decode_value(body) == ValueDecodeError()


def test_empty_value_is_decode_error() -> None:
    assert decode_value(b"") == ValueDecodeError()


def test_single_byte_value_is_decode_error() -> None:
    assert decode_value(b"\x00") == ValueDecodeError()


@pytest.mark.parametrize("version", (0, 1, 2, 3))
def test_value_truncated_offset_is_decode_error(version: int) -> None:
    body = _value_bytes(version)[:2] + b"\x00" * 4
    assert decode_value(body) == ValueDecodeError()


def test_value_v3_truncated_leader_epoch_is_decode_error() -> None:
    body = _value_bytes(3)[:10] + b"\x00" * 2
    assert decode_value(body) == ValueDecodeError()


@pytest.mark.parametrize("version", (0, 1, 2, 3))
def test_value_truncated_metadata_length_prefix_is_decode_error(version: int) -> None:
    prefix_end = 14 if version == 3 else 10
    body = _value_bytes(version)[:prefix_end] + b"\x00"
    assert decode_value(body) == ValueDecodeError()


@pytest.mark.parametrize("version", (0, 1, 2, 3))
def test_value_truncated_metadata_body_is_decode_error(version: int) -> None:
    prefix_end = 14 if version == 3 else 10
    length_prefix = (10).to_bytes(2, "big", signed=True)
    body = _value_bytes(version)[:prefix_end] + length_prefix + b"short"
    assert decode_value(body) == ValueDecodeError()


@pytest.mark.parametrize("version", (0, 1, 2, 3))
def test_value_oversized_metadata_length_prefix_is_decode_error(version: int) -> None:
    prefix_end = 14 if version == 3 else 10
    length_prefix = (32_000).to_bytes(2, "big", signed=True)
    body = _value_bytes(version)[:prefix_end] + length_prefix + b"short"
    assert decode_value(body) == ValueDecodeError()


@pytest.mark.parametrize("version", (0, 1, 2, 3))
def test_value_truncated_commit_timestamp_is_decode_error(version: int) -> None:
    full = _value_bytes(version)
    without_commit_timestamp = full[: len(full) - 8] if version != 1 else full[: len(full) - 16]
    assert decode_value(without_commit_timestamp + b"\x00" * 4) == ValueDecodeError()


def test_value_v1_truncated_expire_timestamp_is_decode_error() -> None:
    full = _value_bytes(1)
    assert decode_value(full[:-8] + b"\x00" * 4) == ValueDecodeError()


def test_value_negative_metadata_length_is_decode_error() -> None:
    body = _value_bytes(0)[:10] + (-1).to_bytes(2, "big", signed=True)
    assert decode_value(body) == ValueDecodeError()


def test_value_invalid_utf8_metadata_is_decode_error() -> None:
    bad = b"\xff\xfe"
    body = (
        _value_bytes(0)[:10]
        + len(bad).to_bytes(2, "big", signed=True)
        + bad
        + (1_000).to_bytes(8, "big", signed=True)
    )
    assert decode_value(body) == ValueDecodeError()


@pytest.mark.parametrize("profile", ("cp79", "cp80", "cp83"))
@pytest.mark.parametrize("scenario", ("classic_commit", "transactional_commit"))
def test_fixture_value_decodes(profile: str, scenario: str) -> None:
    result = decode_value(_fixture_value(profile, scenario))
    assert isinstance(result, OffsetCommitValue)
    assert result.offset >= 0


@pytest.mark.parametrize("profile", ("cp80", "cp83"))
def test_kip848_fixture_value_decodes(profile: str) -> None:
    result = decode_value(_fixture_value(profile, "kip848_commit"))
    assert isinstance(result, OffsetCommitValue)
    assert result.offset >= 0


def test_none_value_is_tombstone() -> None:
    assert decode_value(None) == Tombstone()


def _unsigned_varint(value: int) -> bytes:
    """Encode a Kafka unsigned varint (base-128, continuation bit 0x80)."""
    out = bytearray()
    while True:
        byte = value & 0x7F
        value >>= 7
        if value:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return bytes(out)


def _compact_string(value: str) -> bytes:
    encoded = value.encode("utf-8")
    return _unsigned_varint(len(encoded) + 1) + encoded


def _value_v4_bytes(
    offset: int = 42,
    leader_epoch: int = 5,
    metadata: str = "m",
    commit_timestamp: int = 1_000,
    tagged_fields: tuple[tuple[int, bytes], ...] = (),
) -> bytes:
    """Craft a well-formed flexible (v4) offset-commit value."""
    body = (
        (4).to_bytes(2, "big", signed=True)
        + offset.to_bytes(8, "big", signed=True)
        + leader_epoch.to_bytes(4, "big", signed=True)
        + _compact_string(metadata)
        + commit_timestamp.to_bytes(8, "big", signed=True)
        + _unsigned_varint(len(tagged_fields))
    )
    for tag, data in tagged_fields:
        body += _unsigned_varint(tag) + _unsigned_varint(len(data)) + data
    return body


@pytest.mark.parametrize(
    "tagged_fields",
    (
        (),
        ((7, b"\x01\x02\x03"),),  # unknown tag
        ((0, b"\x00" * 16),),  # tag 0 = topicId (uuid)
        ((0, b"\x00" * 16), (9, b"\xaa")),  # topicId plus an unknown tag
    ),
)
def test_value_v4_with_tagged_fields_decodes(tagged_fields: tuple[tuple[int, bytes], ...]) -> None:
    body = _value_v4_bytes(tagged_fields=tagged_fields)
    assert decode_value(body) == OffsetCommitValue(offset=42)


def test_value_v4_truncated_offset_is_decode_error() -> None:
    body = _value_v4_bytes()[:2] + b"\x00" * 4
    assert decode_value(body) == ValueDecodeError()


def test_value_v4_truncated_leader_epoch_is_decode_error() -> None:
    body = _value_v4_bytes()[:10] + b"\x00" * 2
    assert decode_value(body) == ValueDecodeError()


def test_value_v4_truncated_metadata_length_prefix_is_decode_error() -> None:
    prefix = _value_v4_bytes()[:14]
    non_terminating_varint = b"\xff\xff\xff\xff\xff"
    assert decode_value(prefix + non_terminating_varint) == ValueDecodeError()


def test_value_v4_null_metadata_length_is_decode_error() -> None:
    prefix = _value_v4_bytes()[:14]
    assert decode_value(prefix + b"\x00") == ValueDecodeError()


def test_value_v4_truncated_metadata_body_is_decode_error() -> None:
    prefix = _value_v4_bytes()[:14]
    assert decode_value(prefix + _unsigned_varint(5) + b"ab") == ValueDecodeError()


def test_value_v4_truncated_commit_timestamp_is_decode_error() -> None:
    full = _value_v4_bytes()
    metadata_end = 14 + len(_compact_string("m"))
    assert decode_value(full[:metadata_end] + b"\x00" * 4) == ValueDecodeError()


def test_value_v4_truncated_tagged_field_count_is_decode_error() -> None:
    full = _value_v4_bytes()
    assert decode_value(full[:-1]) == ValueDecodeError()


def test_value_v4_truncated_tagged_field_data_is_decode_error() -> None:
    full = _value_v4_bytes(tagged_fields=((1, b"\xaa\xbb\xcc"),))
    assert decode_value(full[:-1]) == ValueDecodeError()


def test_value_v4_invalid_utf8_metadata_is_decode_error() -> None:
    prefix = _value_v4_bytes()[:14]
    bad = b"\xff\xfe"
    body = prefix + _unsigned_varint(len(bad) + 1) + bad + (1_000).to_bytes(8, "big", signed=True)
    assert decode_value(body) == ValueDecodeError()
