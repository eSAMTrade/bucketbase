import zlib
from base64 import b64encode
from io import SEEK_END, BytesIO, UnsupportedOperation
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import Mock

from aicodesign import ai_blackbox
from botocore.exceptions import ClientError, IncompleteReadError
from botocore.response import StreamingBody
from botocore.session import get_session
from botocore.stub import Stubber
from typing_extensions import override

from bucketbase.aws_s3_bucket import AWSS3Bucket

_BUCKET_NAME = "example-bucket"
_PART_SIZE = 5 * 1024 * 1024
_MULTIPART_REQUEST = {"Bucket": _BUCKET_NAME, "Key": "large.bin", "UploadId": "upload-1"}


@ai_blackbox()
class _NonSeekableStream(BytesIO):
    @override
    @ai_blackbox()
    def seekable(self) -> bool:
        return False

    @override
    @ai_blackbox()
    def seek(self, offset: int, whence: int = 0) -> int:
        raise UnsupportedOperation("seek")

    @override
    @ai_blackbox()
    def tell(self) -> int:
        raise UnsupportedOperation("tell")

    @override
    @ai_blackbox()
    def read(self, size: int = -1) -> bytes:
        if size < 0:
            raise AssertionError("Upload must use bounded reads")
        return super().read(min(size, 1024 * 1024))


@ai_blackbox()
class TestAWSS3Bucket(TestCase):
    @override
    @ai_blackbox()
    def setUp(self) -> None:
        self.client = get_session().create_client("s3", region_name="us-east-1", aws_access_key_id="testing", aws_secret_access_key="testing")
        self.addCleanup(self.client.close)
        self.stubber = Stubber(self.client)
        self.stubber.activate()
        self.addCleanup(self.stubber.deactivate)
        self.addCleanup(self.stubber.assert_no_pending_responses)
        self.bucket = AWSS3Bucket(_BUCKET_NAME, self.client, part_size=_PART_SIZE)

    @staticmethod
    @ai_blackbox()
    def _crc32(body: bytes) -> str:
        return b64encode(zlib.crc32(body).to_bytes(4, "big")).decode("ascii")

    @ai_blackbox()
    def _expect_put(self, name: str, body: bytes) -> None:
        checksum = self._crc32(body)
        params = {"Bucket": _BUCKET_NAME, "Key": name, "Body": body, "ChecksumAlgorithm": "CRC32", "ChecksumCRC32": checksum}
        self.stubber.add_response("put_object", {"ChecksumCRC32": checksum}, params)

    @ai_blackbox()
    def _expect_create_multipart_upload(self) -> None:
        params = {"Bucket": _BUCKET_NAME, "Key": "large.bin", "ChecksumAlgorithm": "CRC32", "ChecksumType": "FULL_OBJECT"}
        self.stubber.add_response("create_multipart_upload", {"UploadId": "upload-1"}, params)

    @ai_blackbox()
    def _expect_part(self, number: int, body: bytes, etag: str) -> str:
        checksum = self._crc32(body)
        params = {**_MULTIPART_REQUEST, "PartNumber": number, "Body": body, "ChecksumAlgorithm": "CRC32", "ChecksumCRC32": checksum}
        self.stubber.add_response("upload_part", {"ETag": etag, "ChecksumCRC32": checksum}, params)
        return checksum

    @ai_blackbox()
    def _expect_two_part_upload(self, first_part: bytes, final_part: bytes, response_checksum: str) -> None:
        self._expect_create_multipart_upload()
        part_1_checksum = self._expect_part(1, first_part, '"etag-1"')
        part_2_checksum = self._expect_part(2, final_part, '"etag-2"')
        parts = [
            {"PartNumber": 1, "ETag": '"etag-1"', "ChecksumCRC32": part_1_checksum},
            {"PartNumber": 2, "ETag": '"etag-2"', "ChecksumCRC32": part_2_checksum},
        ]
        body = first_part + final_part
        params = {
            **_MULTIPART_REQUEST,
            "MultipartUpload": {"Parts": parts},
            "ChecksumCRC32": self._crc32(body),
            "ChecksumType": "FULL_OBJECT",
            "MpuObjectSize": len(body),
        }
        self.stubber.add_response("complete_multipart_upload", {"ChecksumCRC32": response_checksum, "ChecksumType": "FULL_OBJECT"}, params)

    @ai_blackbox()
    def test_put_object_sends_crc32_of_utf8_body(self) -> None:
        self._expect_put("data.txt", "ă".encode("utf-8"))

        self.bucket.put_object(PurePosixPath("data.txt"), "ă")

    @ai_blackbox()
    def test_put_object_raises_oserror_if_response_does_not_confirm_checksum(self) -> None:
        body = b"contents"
        params = {"Bucket": _BUCKET_NAME, "Key": "data.bin", "Body": body, "ChecksumAlgorithm": "CRC32", "ChecksumCRC32": self._crc32(body)}
        wrong_checksum = self._crc32(b"different contents")
        for response in ({}, {"ChecksumCRC32": wrong_checksum}):
            with self.subTest(response=response):
                self.stubber.add_response("put_object", response, params)

                with self.assertRaises(OSError):
                    self.bucket.put_object("data.bin", body)

    @ai_blackbox()
    def test_put_object_stream_sends_empty_body_with_crc32(self) -> None:
        self._expect_put("empty.bin", b"")

        with _NonSeekableStream() as stream:
            self.bucket.put_object_stream("empty.bin", stream)
            self.assertFalse(stream.closed)

    @ai_blackbox()
    def test_put_object_stream_uses_single_put_at_part_size_with_short_reads(self) -> None:
        body = b"a" * _PART_SIZE
        self._expect_put("at-threshold.bin", body)

        with _NonSeekableStream(body) as stream:
            self.bucket.put_object_stream("at-threshold.bin", stream)

    @ai_blackbox()
    def test_put_object_stream_sends_part_and_full_object_crc32_with_short_reads(self) -> None:
        first_part = b"a" * _PART_SIZE
        final_part = b"final"
        body = first_part + final_part
        full_checksum = self._crc32(body)
        self._expect_two_part_upload(first_part, final_part, full_checksum)

        with _NonSeekableStream(body) as stream:
            self.bucket.put_object_stream("large.bin", stream)

    @ai_blackbox()
    def test_put_object_reports_checksum_mismatch_without_aborting_completed_upload(self) -> None:
        first_part = b"a" * _PART_SIZE
        final_part = b"final"
        wrong_checksum = self._crc32(b"different contents")
        self._expect_two_part_upload(first_part, final_part, wrong_checksum)
        abort_attempt = Mock()
        self.client.meta.events.register_first("before-parameter-build.s3.AbortMultipartUpload", abort_attempt)

        with self.assertRaises(OSError):
            self.bucket.put_object("large.bin", first_part + final_part)

        abort_attempt.assert_not_called()

    @ai_blackbox()
    def test_put_object_aborts_multipart_upload_when_upload_part_fails(self) -> None:
        first_part = b"a" * _PART_SIZE
        self._expect_create_multipart_upload()
        params = {**_MULTIPART_REQUEST, "PartNumber": 1, "Body": first_part, "ChecksumAlgorithm": "CRC32", "ChecksumCRC32": self._crc32(first_part)}
        self.stubber.add_client_error("upload_part", service_error_code="InternalError", http_status_code=500, expected_params=params)
        self.stubber.add_response("abort_multipart_upload", {}, _MULTIPART_REQUEST)

        with self.assertRaises(ClientError) as failed_upload:
            self.bucket.put_object("large.bin", first_part + b"b")

        self.assertEqual(failed_upload.exception.response["Error"]["Code"], "InternalError")

    @ai_blackbox()
    def test_fput_object_sends_file_data_and_crc32(self) -> None:
        self._expect_put("remote.bin", b"file data")

        with TemporaryDirectory() as directory:
            source = Path(directory) / "local.bin"
            source.write_bytes(b"file data")
            self.bucket.fput_object("remote.bin", source)

    @ai_blackbox()
    def test_fget_object_keeps_existing_file_when_response_is_incomplete(self) -> None:
        raw_body = BytesIO(b"partial")
        params = {"Bucket": _BUCKET_NAME, "Key": "remote.bin"}
        self.stubber.add_response("get_object", {"Body": StreamingBody(raw_body, 20), "ContentLength": 20}, params)

        with TemporaryDirectory() as directory:
            target = Path(directory) / "local.bin"
            target.write_bytes(b"original")

            with self.assertRaises(IncompleteReadError):
                self.bucket.fget_object("remote.bin", target)

            self.assertEqual(target.read_bytes(), b"original")
            self.assertEqual(list(target.parent.iterdir()), [target])

        self.assertTrue(raw_body.closed)

    @ai_blackbox()
    def test_open_write_sends_written_data_and_crc32_when_context_exits(self) -> None:
        self._expect_put("stream.bin", b"firstsecond")

        with self.bucket.open_write("stream.bin") as stream:
            stream.write(b"first")
            stream.write(b"second")

    @ai_blackbox()
    def test_get_object_reads_and_closes_response_body(self) -> None:
        raw_body = BytesIO(b"contents")
        params = {"Bucket": _BUCKET_NAME, "Key": "data.bin"}
        self.stubber.add_response("get_object", {"Body": StreamingBody(raw_body, 8), "ContentLength": 8}, params)

        content = self.bucket.get_object("data.bin")

        self.assertEqual(content, b"contents")
        self.assertTrue(raw_body.closed)

    @ai_blackbox()
    def test_get_object_raises_file_not_found_for_missing_key(self) -> None:
        params = {"Bucket": _BUCKET_NAME, "Key": "missing.bin"}
        self.stubber.add_client_error("get_object", service_error_code="NoSuchKey", http_status_code=404, expected_params=params)

        with self.assertRaises(FileNotFoundError):
            self.bucket.get_object("missing.bin")

    @ai_blackbox()
    def test_get_size_uses_object_metadata(self) -> None:
        params = {"Bucket": _BUCKET_NAME, "Key": "data.bin"}
        self.stubber.add_response("head_object", {"ContentLength": 42}, params)

        self.assertEqual(self.bucket.get_size("data.bin"), 42)

    @ai_blackbox()
    def test_exists_returns_false_for_missing_object(self) -> None:
        params = {"Bucket": _BUCKET_NAME, "Key": "missing.bin"}
        self.stubber.add_client_error("head_object", service_error_code="404", http_status_code=404, expected_params=params)

        self.assertFalse(self.bucket.exists("missing.bin"))

    @ai_blackbox()
    def test_get_object_stream_seeks_and_reads_range_with_etag_when_head_has_version_id(self) -> None:
        params = {"Bucket": _BUCKET_NAME, "Key": "data.bin"}
        etag = '"original-etag"'
        self.stubber.add_response("head_object", {"ContentLength": 8, "ETag": etag, "VersionId": "v1"}, params)
        tail = BytesIO(b"fgh")
        range_response = {"Body": StreamingBody(tail, 3), "ContentLength": 3, "ContentRange": "bytes 5-7/8", "ETag": etag, "VersionId": "v1"}
        self.stubber.add_response("get_object", range_response, {**params, "Range": "bytes=5-7", "IfMatch": etag})

        with self.bucket.get_object_stream("data.bin") as stream:
            self.assertTrue(stream.readable())
            self.assertTrue(stream.seekable())
            self.assertEqual(stream.seek(-3, SEEK_END), 5)
            buffer = bytearray(3)
            self.assertEqual(stream.readinto(buffer), 3)
            self.assertEqual(buffer, b"fgh")
            self.assertEqual(stream.tell(), 8)
            self.assertEqual(stream.read(1), b"")

        self.assertTrue(tail.closed)

    @ai_blackbox()
    def test_get_object_stream_reads_all_remaining_bytes_with_one_get(self) -> None:
        params = {"Bucket": _BUCKET_NAME, "Key": "data.bin"}
        etag = '"original-etag"'
        content = b"prefix" + b"a" * (16 * 1024)
        size = len(content)
        self.stubber.add_response("head_object", {"ContentLength": size, "ETag": etag}, params)
        raw_body = BytesIO(content[6:])
        response = {"Body": StreamingBody(raw_body, size - 6), "ContentLength": size - 6, "ContentRange": f"bytes 6-{size - 1}/{size}"}
        self.stubber.add_response("get_object", response, {**params, "Range": f"bytes=6-{size - 1}", "IfMatch": etag})

        with self.bucket.get_object_stream("data.bin") as stream:
            stream.seek(6)
            actual = stream.read()

        self.assertEqual(actual, content[6:])
        self.assertTrue(raw_body.closed)

    @ai_blackbox()
    def test_get_object_stream_raises_oserror_and_closes_truncated_response(self) -> None:
        params = {"Bucket": _BUCKET_NAME, "Key": "data.bin"}
        etag = '"original-etag"'
        self.stubber.add_response("head_object", {"ContentLength": 8, "ETag": etag}, params)
        raw_body = BytesIO(b"part")
        response = {"Body": StreamingBody(raw_body, 8), "ContentLength": 8, "ContentRange": "bytes 0-7/8"}
        self.stubber.add_response("get_object", response, {**params, "Range": "bytes=0-7", "IfMatch": etag})

        with self.bucket.get_object_stream("data.bin") as stream:
            with self.assertRaises(OSError):
                stream.read()

        self.assertTrue(raw_body.closed)

    @ai_blackbox()
    def test_get_object_stream_rejects_same_length_response_for_different_range(self) -> None:
        params = {"Bucket": _BUCKET_NAME, "Key": "data.bin"}
        etag = '"original-etag"'
        self.stubber.add_response("head_object", {"ContentLength": 8, "ETag": etag}, params)
        raw_body = BytesIO(b"bcd")
        response = {"Body": StreamingBody(raw_body, 3), "ContentLength": 3, "ContentRange": "bytes 1-3/8"}
        self.stubber.add_response("get_object", response, {**params, "Range": "bytes=5-7", "IfMatch": etag})

        with self.bucket.get_object_stream("data.bin") as stream:
            stream.seek(-3, SEEK_END)
            with self.assertRaises(OSError):
                stream.read()

        self.assertTrue(raw_body.closed)

    @ai_blackbox()
    def test_get_object_stream_raises_oserror_if_object_changes(self) -> None:
        params = {"Bucket": _BUCKET_NAME, "Key": "data.bin"}
        etag = '"original-etag"'
        self.stubber.add_response("head_object", {"ContentLength": 3, "ETag": etag}, params)
        range_params = {**params, "Range": "bytes=0-2", "IfMatch": etag}
        self.stubber.add_client_error("get_object", service_error_code="PreconditionFailed", http_status_code=412, expected_params=range_params)

        with self.bucket.get_object_stream("data.bin") as stream:
            with self.assertRaises(OSError):
                stream.read()

    @ai_blackbox()
    def test_list_objects_follows_continuation_token(self) -> None:
        params = {"Bucket": _BUCKET_NAME, "Prefix": "data/"}
        first_page = {"IsTruncated": True, "NextContinuationToken": "token-2", "Contents": [{"Key": "data/first.bin"}]}
        second_page = {"IsTruncated": False, "Contents": [{"Key": "data/nested/second.bin"}]}
        self.stubber.add_response("list_objects_v2", first_page, params)
        self.stubber.add_response("list_objects_v2", second_page, {**params, "ContinuationToken": "token-2"})

        names = self.bucket.list_objects("data/")

        self.assertEqual(list(names), [PurePosixPath("data/first.bin"), PurePosixPath("data/nested/second.bin")])

    @ai_blackbox()
    def test_shallow_list_objects_returns_keys_and_prefixes(self) -> None:
        params = {"Bucket": _BUCKET_NAME, "Prefix": "data/", "Delimiter": "/"}
        page = {"IsTruncated": False, "Contents": [{"Key": "data/file.bin"}], "CommonPrefixes": [{"Prefix": "data/nested/"}]}
        self.stubber.add_response("list_objects_v2", page, params)

        listing = self.bucket.shallow_list_objects("data/")

        self.assertEqual(list(listing.objects), [PurePosixPath("data/file.bin")])
        self.assertEqual(list(listing.prefixes), ["data/nested/"])

    @ai_blackbox()
    def test_remove_objects_batches_keys_and_returns_per_key_errors(self) -> None:
        names = [f"file-{index}.bin" for index in range(1001)]
        first_batch = [{"Key": name} for name in names[:1000]]
        last_batch = [{"Key": names[-1]}]
        self.stubber.add_response("delete_objects", {}, {"Bucket": _BUCKET_NAME, "Delete": {"Objects": first_batch, "Quiet": True}})
        response = {"Errors": [{"Key": names[-1], "Code": "AccessDenied", "Message": "Cannot delete object"}]}
        self.stubber.add_response("delete_objects", response, {"Bucket": _BUCKET_NAME, "Delete": {"Objects": last_batch, "Quiet": True}})

        errors = self.bucket.remove_objects(iter(names))

        self.assertEqual([(error.name, error.code, error.message) for error in errors], [(names[-1], "AccessDenied", "Cannot delete object")])
