# Copyright (c) 2023 Airbyte, Inc., all rights reserved.

import csv
import datetime
import io
import struct
import zipfile
from unittest.mock import MagicMock, patch

import pytest
from source_s3.v4.zip_reader import DecompressedStream, RemoteFileInsideArchive, ZipContentReader, ZipFileHandler


# Mocking the S3 client and config for testing
@pytest.fixture
def mock_s3_client():
    return MagicMock()


@pytest.fixture
def mock_config():
    return MagicMock(bucket="test-bucket")


@pytest.fixture
def zip_file_handler(mock_s3_client, mock_config):
    return ZipFileHandler(mock_s3_client, mock_config)


def test_fetch_data_from_s3(zip_file_handler):
    zip_file_handler._fetch_data_from_s3("test_file", 0, 10)
    zip_file_handler.s3_client.get_object.assert_called_with(Bucket="test-bucket", Key="test_file", Range="bytes=0-9")


def test_find_signature(zip_file_handler):
    zip_file_handler.s3_client.head_object.return_value = {"ContentLength": 1024}

    # Mocking the _fetch_data_from_s3 method
    zip_file_handler._fetch_data_from_s3 = MagicMock(return_value=b"test" + ZipFileHandler.EOCD_SIGNATURE + b"data")

    result = zip_file_handler._find_signature("test_file", ZipFileHandler.EOCD_SIGNATURE)
    assert ZipFileHandler.EOCD_SIGNATURE in result


def test_get_central_directory_start(zip_file_handler):
    zip_file_handler._find_signature = MagicMock(return_value=b"\x00" * 16 + struct.pack("<L", 12345))
    zip_file_handler._find_signature.return_value = b"\x00" * 16 + struct.pack("<L", 12345)
    assert zip_file_handler._get_central_directory_start("test_file") == 12345


def test_get_zip_files(zip_file_handler):
    zip_file_handler._get_central_directory_start = MagicMock(return_value=0)
    zip_file_handler._fetch_data_from_s3 = MagicMock(return_value=b"dummy_data")
    with patch("io.BytesIO", return_value=MagicMock(spec=io.BytesIO)):
        with patch("zipfile.ZipFile", return_value=MagicMock(spec=zipfile.ZipFile)):
            result, cd_start = zip_file_handler.get_zip_files("test_file")
            assert cd_start == 0


def test_decompressed_stream_seek():
    mock_file = MagicMock(spec=io.IOBase)
    mock_file.read = MagicMock()
    mock_file.read.return_value = b"test"

    # Mocking the tell method to return 0
    mock_file.tell.return_value = 0

    file_info = RemoteFileInsideArchive(
        uri="test_file.csv",
        last_modified=datetime.datetime(2022, 12, 28),
        start_offset=0,
        compressed_size=100,
        uncompressed_size=200,
        compression_method=zipfile.ZIP_STORED,
    )
    stream = DecompressedStream(mock_file, file_info)
    assert stream.seek(2) == 2


def test_decompressed_stream_seek_out_of_bounds():
    mock_file = MagicMock(spec=io.IOBase)
    mock_file.read = MagicMock()
    mock_file.read.return_value = b"test"

    mock_file.tell.return_value = 0

    file_info = RemoteFileInsideArchive(
        uri="test_file.csv",
        last_modified=datetime.datetime(2022, 12, 28),
        start_offset=0,
        compressed_size=4,
        uncompressed_size=8,
        compression_method=zipfile.ZIP_STORED,
    )
    stream = DecompressedStream(mock_file, file_info)
    assert stream.seek(10) == 8  # Assumes the seek will adjust to the file's size


def test_zip_content_reader_readline():
    mock_stream = MagicMock(spec=DecompressedStream)
    mock_stream.read.return_value = b"test\n"
    reader = ZipContentReader(mock_stream, encoding="utf-8")
    assert reader.readline() == "test\n"


def test_zip_content_reader_read():
    mock_stream = MagicMock(spec=DecompressedStream)
    mock_stream.read.return_value = b"test_data"
    reader = ZipContentReader(mock_stream, encoding="utf-8")
    assert reader.read(4) == "test"


def test_zip_content_reader_readline_newline_combinations():
    # Test for "\n" newline
    mock_stream = MagicMock(spec=DecompressedStream)
    mock_stream.read.side_effect = [b"test1\n", b""]
    reader = ZipContentReader(mock_stream, encoding="utf-8")
    assert reader.readline() == "test1\n"

    # Test for "\r" newline
    mock_stream.read.side_effect = [b"test2\r", b""]
    reader = ZipContentReader(mock_stream, encoding="utf-8")
    assert reader.readline() == "test2\r"

    # Test for "\r\n" newline
    mock_stream.read.side_effect = [b"test3\r", b"\n", b""]
    reader = ZipContentReader(mock_stream, encoding="utf-8")
    assert reader.readline() == "test3\r\n"


def test_zip_content_reader_iteration():
    # Setting up mock stream to return sequential strings ending in various newline combinations
    mock_stream = MagicMock(spec=DecompressedStream)
    mock_stream.read.side_effect = [b"line1\n", b"line2\r", b"line3\r\n", b"line4\n", b""]
    reader = ZipContentReader(mock_stream, encoding="utf-8")

    # Extract lines from the reader using iteration
    lines = list(reader)

    # Verify the lines extracted match expected values
    assert lines == ["line1\n", "line2\r", "line3\r\n", "line4\n"]


def _zip_content_reader(content: bytes, encoding: str, buffer_size: int) -> ZipContentReader:
    archive = io.BytesIO()
    with zipfile.ZipFile(archive, "w", zipfile.ZIP_DEFLATED) as zip_file:
        zip_file.writestr("test_file.csv", content)
        info = zip_file.getinfo("test_file.csv")
    file_info = RemoteFileInsideArchive(
        uri="test_file.zip#test_file.csv",
        last_modified=datetime.datetime(2022, 12, 28),
        start_offset=info.header_offset,
        compressed_size=info.compress_size,
        uncompressed_size=info.file_size,
        compression_method=info.compress_type,
    )
    return ZipContentReader(DecompressedStream(archive, file_info), encoding, buffer_size)


@pytest.mark.parametrize("buffer_size", [1, 7, 1024])
@pytest.mark.parametrize("encoding", ["utf8", "utf_8_sig", "utf_16", "shift_jis", "ascii"])
def test_zip_content_reader_multi_byte_characters(encoding, buffer_size):
    rows = [["id", "name"], ["1", "Tokyo"], ["2", "Osaka" if encoding == "ascii" else "\u6771\u4eac"], ["3", "a\nb"]]
    text = io.StringIO()
    csv.writer(text).writerows(rows)
    reader = _zip_content_reader(text.getvalue().encode(encoding), encoding, buffer_size)

    assert list(csv.reader(reader)) == rows

    # the parsers read a file again from the start after they have read its header
    reader.seek(0)
    assert list(csv.reader(reader)) == rows


def test_zip_content_reader_raises_on_invalid_bytes():
    reader = _zip_content_reader(b"id,name\n1,Jos\xe9", "utf8", 1024)

    with pytest.raises(UnicodeDecodeError):
        list(csv.reader(reader))
