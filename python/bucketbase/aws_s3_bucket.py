import base64

# botocore is optional and is loaded only when the AWS backend is used.
# pylint: disable=import-outside-toplevel
import io
import logging
import zlib
from contextlib import closing
from itertools import islice
from pathlib import Path, PurePosixPath
from shutil import copyfileobj
from tempfile import NamedTemporaryFile
from typing import Any, BinaryIO, Iterable

from aicodesign import ai_blackbox
from streamerate import slist
from typing_extensions import override

from bucketbase.errors import DeleteError
from bucketbase.ibucket import ObjectStream, ShallowListing
from bucketbase.s3_based_bucket import S3BasedBucket

_MISSING_OBJECT = {"404", "NoSuchKey", "NotFound"}


@ai_blackbox()
class _S3RangeReader(io.RawIOBase):
    @ai_blackbox()
    def __init__(self, client: Any, bucket: str, key: str, size: int, etag: str) -> None:  # pylint: disable=too-many-positional-arguments
        super().__init__()
        self._client = client
        self._bucket = bucket
        self._key = key
        self._size = size
        self._etag = etag
        self._position = 0

    @override
    @ai_blackbox()
    def readable(self) -> bool:
        self._check_open()
        return True

    @override
    @ai_blackbox()
    def seekable(self) -> bool:
        self._check_open()
        return True

    @override
    @ai_blackbox()
    def tell(self) -> int:
        self._check_open()
        return self._position

    @override
    @ai_blackbox()
    def seek(self, offset: int, whence: int = io.SEEK_SET) -> int:
        self._check_open()
        origins = {io.SEEK_SET: 0, io.SEEK_CUR: self._position, io.SEEK_END: self._size}
        if whence not in origins:
            raise ValueError(f"Invalid whence: {whence}")
        position = origins[whence] + offset
        if position < 0:
            raise ValueError(f"Negative seek position: {position}")
        self._position = position
        return position

    @override
    @ai_blackbox()
    def read(self, size: int | None = -1) -> bytes:
        from botocore.exceptions import BotoCoreError, ClientError

        self._check_open()
        remaining = self._size - self._position
        length = remaining if size is None or size < 0 else min(size, remaining)
        if length <= 0:
            return b""
        end = self._position + length - 1
        expected_range = f"bytes {self._position}-{end}/{self._size}"
        try:
            response = self._client.get_object(Bucket=self._bucket, Key=self._key, Range=f"bytes={self._position}-{end}", IfMatch=self._etag)
            with closing(response["Body"]) as body:
                if response.get("ContentRange") != expected_range:
                    raise OSError(f"S3 returned an unexpected range for {self._key}: expected {expected_range}")
                data: bytes = body.read()
        except ClientError as exc:
            code = exc.response["Error"]["Code"]
            if code in _MISSING_OBJECT or code in {"PreconditionFailed", "412"}:
                raise OSError(f"Object {self._key} changed while the stream was open") from exc
            raise
        except BotoCoreError as exc:
            raise OSError(f"Could not read {expected_range} from S3 object {self._key}") from exc
        if len(data) != length:
            raise OSError(f"Expected {length} bytes from {self._key} at offset {self._position}, but received {len(data)}")
        self._position += length
        return data

    @override
    @ai_blackbox()
    def readall(self) -> bytes:
        return self.read()

    @override
    @ai_blackbox()
    def readinto(self, buffer: bytearray | memoryview) -> int:
        data: bytes = self.read(len(buffer))
        buffer[: len(data)] = data
        return len(data)

    @ai_blackbox()
    def _check_open(self) -> None:
        self._checkClosed()


@ai_blackbox()
class AWSS3Bucket(S3BasedBucket):
    """Amazon S3 bucket using a botocore S3 client.

    Uploads send a full-object CRC32 for server validation and compare it with
    the checksum in the upload response. Multipart uploads also send CRC32
    for each part. A source stream is read once and left open.
    """

    DEFAULT_PART_SIZE = 16 * 1024 * 1024
    _MIN_PART_SIZE = 5 * 1024 * 1024
    _MAX_PART_SIZE = 5 * 1024 * 1024 * 1024
    _MAX_PARTS = 10_000
    _READ_BUFFER_SIZE = 128 * 1024
    _DELETE_BATCH_SIZE = 1_000

    @ai_blackbox()
    def __init__(self, bucket_name: str, s3_client: Any, *, part_size: int = DEFAULT_PART_SIZE) -> None:
        # Botocore generates service clients and operation signatures at runtime.
        if type(part_size) is not int or not self._MIN_PART_SIZE <= part_size <= self._MAX_PART_SIZE:  # pylint: disable=unidiomatic-typecheck
            raise ValueError("part_size must be an integer between 5 MiB and 5 GiB")
        self._bucket_name = bucket_name
        self._client = s3_client
        self._part_size = part_size

    @staticmethod
    @ai_blackbox()
    def _encode_crc32(checksum: int) -> str:
        return base64.b64encode(checksum.to_bytes(4, "big")).decode("ascii")

    @staticmethod
    @ai_blackbox()
    def _read_part(stream: BinaryIO, size: int) -> bytes:
        data = stream.read(size)
        if data is None:
            raise BlockingIOError("S3 upload requires a blocking stream")
        if not data or len(data) == size:
            return data
        part = bytearray(data)
        while len(part) < size:
            data = stream.read(size - len(part))
            if data is None:
                raise BlockingIOError("S3 upload requires a blocking stream")
            if not data:
                break
            part.extend(data)
        return bytes(part)

    @staticmethod
    @ai_blackbox()
    def _verify_checksum(key: str, expected: str, received: str | None) -> None:
        if received != expected:
            raise OSError(f"S3 did not confirm the CRC32 for {key}: expected {expected}, received {received!r}")

    @override
    @ai_blackbox()
    def put_object(self, name: PurePosixPath | str, content: str | bytes | bytearray) -> None:
        with io.BytesIO(self._encode_content(content)) as stream:
            self.put_object_stream(name, stream)

    @override
    @ai_blackbox()
    def fput_object(self, name: PurePosixPath | str, file_path: Path) -> None:
        name = self._validate_name(name)
        with file_path.open("rb") as stream:
            self.put_object_stream(name, stream)

    @override
    @ai_blackbox()
    def put_object_stream(self, name: PurePosixPath | str, stream: BinaryIO) -> None:
        key = self._validate_name(name)
        first = self._read_part(stream, self._part_size)
        next_byte = self._read_part(stream, 1) if len(first) == self._part_size else b""
        if next_byte:
            self._upload_multipart(key, stream, first, next_byte)
        else:
            checksum = self._encode_crc32(zlib.crc32(first))
            response = self._client.put_object(Bucket=self._bucket_name, Key=key, Body=first, ChecksumAlgorithm="CRC32", ChecksumCRC32=checksum)
            self._verify_checksum(key, checksum, response.get("ChecksumCRC32"))

    @ai_blackbox()
    def _upload_multipart(self, key: str, stream: BinaryIO, part: bytes, next_byte: bytes) -> None:
        target = {"Bucket": self._bucket_name, "Key": key}
        upload = self._client.create_multipart_upload(**target, ChecksumAlgorithm="CRC32", ChecksumType="FULL_OBJECT")
        upload_id = upload["UploadId"]
        full_crc = 0
        object_size = 0
        parts: list[dict[str, int | str]] = []
        try:
            while part:
                part_number = len(parts) + 1
                if part_number > self._MAX_PARTS:
                    raise ValueError("S3 multipart upload exceeds 10,000 parts. Use a larger part_size.")
                checksum = self._encode_crc32(zlib.crc32(part))
                full_crc = zlib.crc32(part, full_crc)
                object_size += len(part)
                response = self._client.upload_part(**target, UploadId=upload_id, PartNumber=part_number, Body=part, ChecksumAlgorithm="CRC32", ChecksumCRC32=checksum)
                parts.append({"PartNumber": part_number, "ETag": response["ETag"], "ChecksumCRC32": checksum})
                part = next_byte + self._read_part(stream, self._part_size - len(next_byte))
                next_byte = b""

            checksum = self._encode_crc32(full_crc)
            response = self._client.complete_multipart_upload(
                **target,
                UploadId=upload_id,
                MultipartUpload={"Parts": parts},
                ChecksumCRC32=checksum,
                ChecksumType="FULL_OBJECT",
                MpuObjectSize=object_size,
            )
        except BaseException as exc:
            try:
                self._client.abort_multipart_upload(**target, UploadId=upload_id)
            except Exception:  # pylint: disable=broad-exception-caught
                # The upload failure is the error the caller can act on.
                logging.getLogger(__name__).exception("Failed to abort S3 multipart upload %s after %s", upload_id, type(exc).__name__)
            raise
        self._verify_checksum(key, checksum, response.get("ChecksumCRC32"))

    @ai_blackbox()
    def _get_body(self, name: PurePosixPath | str) -> BinaryIO:
        from botocore.exceptions import ClientError

        key = self._validate_name(name)
        try:
            response = self._client.get_object(Bucket=self._bucket_name, Key=key)
        except ClientError as exc:
            if exc.response["Error"]["Code"] in _MISSING_OBJECT:
                raise FileNotFoundError(f"S3 object {key} not found in bucket {self._bucket_name}") from exc
            raise
        body: BinaryIO = response["Body"]
        return body

    @ai_blackbox()
    def _head(self, name: PurePosixPath | str) -> dict[str, Any]:
        from botocore.exceptions import ClientError

        key = self._validate_name(name)
        try:
            info: dict[str, Any] = self._client.head_object(Bucket=self._bucket_name, Key=key)
            return info
        except ClientError as exc:
            if exc.response["Error"]["Code"] in _MISSING_OBJECT:
                raise FileNotFoundError(f"S3 object {key} not found in bucket {self._bucket_name}") from exc
            raise

    @override
    @ai_blackbox()
    def get_object(self, name: PurePosixPath | str) -> bytes:
        with closing(self._get_body(name)) as body:
            content: bytes = body.read()
            return content

    @override
    @ai_blackbox()
    def fget_object(self, name: PurePosixPath | str, file_path: Path) -> None:
        with closing(self._get_body(name)) as body:
            tmp_path: Path | None = None
            try:
                with NamedTemporaryFile(dir=file_path.parent, suffix=".part", delete=False) as tmp:
                    tmp_path = Path(tmp.name)
                    copyfileobj(body, tmp, length=self._READ_BUFFER_SIZE)
                tmp_path.replace(file_path)
            finally:
                if tmp_path is not None:
                    tmp_path.unlink(missing_ok=True)

    @override
    @ai_blackbox()
    def get_object_stream(self, name: PurePosixPath | str) -> ObjectStream:
        info = self._head(name)
        reader = _S3RangeReader(self._client, self._bucket_name, str(name), info["ContentLength"], info["ETag"])
        return ObjectStream(io.BufferedReader(reader, buffer_size=self._READ_BUFFER_SIZE), PurePosixPath(name))

    @override
    @ai_blackbox()
    def get_size(self, name: PurePosixPath | str) -> int:
        size: int = self._head(name)["ContentLength"]
        return size

    @override
    @ai_blackbox()
    def exists(self, name: PurePosixPath | str) -> bool:
        try:
            self._head(name)
        except FileNotFoundError:
            return False
        return True

    @override
    @ai_blackbox()
    def list_objects(self, prefix: PurePosixPath | str = "") -> slist[PurePosixPath]:
        self._split_prefix(prefix)
        pages = self._client.get_paginator("list_objects_v2").paginate(Bucket=self._bucket_name, Prefix=str(prefix))
        return slist(PurePosixPath(entry["Key"]) for page in pages for entry in page.get("Contents", []))

    @override
    @ai_blackbox()
    def shallow_list_objects(self, prefix: PurePosixPath | str = "") -> ShallowListing:
        self._split_prefix(prefix)
        pages = self._client.get_paginator("list_objects_v2").paginate(Bucket=self._bucket_name, Prefix=str(prefix), Delimiter="/")
        objects: slist[PurePosixPath] = slist()
        prefixes: slist[str] = slist()
        for page in pages:
            objects.extend(PurePosixPath(entry["Key"]) for entry in page.get("Contents", []) if not entry["Key"].endswith("/"))
            prefixes.extend(entry["Prefix"] for entry in page.get("CommonPrefixes", []))
        return ShallowListing(objects, prefixes)

    @override
    @ai_blackbox()
    def remove_objects(self, names: Iterable[PurePosixPath | str]) -> slist[DeleteError]:
        validated_names = map(self._validate_name, names)
        errors: slist[DeleteError] = slist()
        while batch := list(islice(validated_names, self._DELETE_BATCH_SIZE)):
            response = self._client.delete_objects(Bucket=self._bucket_name, Delete={"Objects": [{"Key": key} for key in batch], "Quiet": True})
            errors.extend(DeleteError(error["Code"], error["Message"], error["Key"]) for error in response.get("Errors", []))
        return errors
