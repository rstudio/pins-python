from datetime import datetime
from io import BytesIO

import pytest
import xxhash

from pins.errors import PinsVersionError
from pins.versions import Version

EXAMPLE_DATE = datetime(2021, 1, 2, 13, 58, 59)


@pytest.fixture
def bytes_():
    return BytesIO(b"123"), xxhash.xxh64(b"123").hexdigest()


def test_version_from_string():
    version = Version.from_string("20220209T220116Z-baf3f")
    assert str(version.created) == "2022-02-09 22:01:16"
    assert version.hash == "baf3f"


def test_version_from_string_too_many_hyphens():
    with pytest.raises(
        PinsVersionError, match="version string can only have 1 '-', but contains 2"
    ):
        Version.from_string("20220209T220116Z-baf3f-")


def test_version_from_string_too_few_hyphens():
    with pytest.raises(
        PinsVersionError, match="version string can only have 1 '-', but contains 0"
    ):
        Version.from_string("20220209T220116Zbaf3f")


def test_version_from_string_baddate():
    with pytest.raises(PinsVersionError, match="Invalid date part of version: bug"):
        Version.from_string("bug-baf3f")


def test_version_hash_file(bytes_):
    f_bytes, digest = bytes_
    assert Version.hash_file(f_bytes) == digest


def test_version_from_files(bytes_):
    f_bytes, digest = bytes_
    v = Version.from_files([f_bytes], EXAMPLE_DATE)

    assert v.hash == digest
    assert v.created == EXAMPLE_DATE


def test_version_from_files_multiple():
    files = [BytesIO(b"123"), BytesIO(b"456")]
    v = Version.from_files(files, EXAMPLE_DATE)

    combined = xxhash.xxh64(b"123").hexdigest() + xxhash.xxh64(b"456").hexdigest()
    assert v.hash == xxhash.xxh64(combined.encode("utf-8")).hexdigest()
    assert v.created == EXAMPLE_DATE


MIB = 1024 * 1024


class TrackingStream(BytesIO):
    def __init__(self, data):
        super().__init__(data)
        self.read_sizes = []

    def read(self, size=-1):
        self.read_sizes.append(size)
        return super().read(size)


@pytest.mark.parametrize(
    "size",
    [0, 1, MIB - 1, MIB, MIB + 1, 3 * MIB],
)
def test_version_hash_file_chunk_boundaries(size):
    data = (bytes(range(256)) * (size // 256 + 1))[:size]

    assert Version.hash_file(BytesIO(data)) == (xxhash.xxh64(data).hexdigest())


def test_version_hash_file_bounded_reads():
    data = b"x" * (3 * MIB + 1)
    stream = TrackingStream(data)

    digest = Version.hash_file(stream)

    assert digest == xxhash.xxh64(data).hexdigest()
    assert len(stream.read_sizes) > 1
    assert all(0 < size <= MIB for size in stream.read_sizes)


@pytest.mark.parametrize(
    "block_size",
    [1, 1024, MIB, 4 * MIB, -1],
)
def test_version_hash_file_custom_block_size(block_size):
    data = b"pins hashing compatibility" * 100

    digest = Version.hash_file(
        BytesIO(data),
        block_size=block_size,
    )

    assert digest == xxhash.xxh64(data).hexdigest()


def test_version_from_large_stream():
    data = b"x" * (3 * MIB + 1)
    stream = TrackingStream(data)

    version = Version.from_files([stream], EXAMPLE_DATE)

    assert version.hash == xxhash.xxh64(data).hexdigest()
    assert version.created == EXAMPLE_DATE
    assert not stream.closed
    assert len(stream.read_sizes) > 1
    assert all(0 < size <= MIB for size in stream.read_sizes)


def test_version_from_large_file(tmp_path):
    path = tmp_path / "large_file.bin"
    data = b"x" * (3 * MIB + 1)

    path.write_bytes(data)

    version = Version.from_files([path], EXAMPLE_DATE)

    assert version.hash == xxhash.xxh64(data).hexdigest()
    assert version.created == EXAMPLE_DATE
