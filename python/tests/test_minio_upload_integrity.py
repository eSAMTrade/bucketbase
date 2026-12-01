from base64 import b64encode
from dataclasses import dataclass
from hashlib import md5, sha256
from io import BytesIO, UnsupportedOperation
from unittest import TestCase
from unittest.mock import patch
from urllib.parse import SplitResult, parse_qs, urlsplit

from aicodesign import ai_blackbox
from minio.helpers import MIN_PART_SIZE
from typing_extensions import override
from urllib3 import HTTPHeaderDict, HTTPResponse, PoolManager

from bucketbase.minio_bucket import MinioBucket, build_minio_client

_BUCKET_NAME = "example-bucket"
_OBJECT_NAME = "data.bin"
_PAYLOAD_SHA256 = "x-amz-content-sha256"


@ai_blackbox()
class _NonSeekableStream(BytesIO):
    @ai_blackbox()
    def __init__(self, initial_bytes: bytes) -> None:
        super().__init__(initial_bytes)
        self.eof_observed = False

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
    def read(self, size: int = -1) -> bytes:
        data = super().read(size)
        if size < 0 or (size > 0 and len(data) < size):
            self.eof_observed = True
        return data


@dataclass(frozen=True)
@ai_blackbox()
class _Request:
    method: str
    url: SplitResult
    body: bytes | None
    headers: HTTPHeaderDict


@ai_blackbox()
class TestMinioUploadIntegrity(TestCase):
    @override
    @ai_blackbox()
    def setUp(self) -> None:
        self.requests: list[_Request] = []
        transport = patch.object(PoolManager, "urlopen", autospec=True, side_effect=self._respond)
        self.transport = transport.start()
        self.addCleanup(transport.stop)

    @staticmethod
    @ai_blackbox()
    def _make_bucket(secure: bool) -> MinioBucket:
        client = build_minio_client("minio.example.test", "access", "testing", secure=secure)
        return MinioBucket(_BUCKET_NAME, client, part_size=MIN_PART_SIZE)

    @ai_blackbox()
    def _respond(self, pool: PoolManager, method: str, url: str, *, body: bytes | None, headers: HTTPHeaderDict, preload_content: bool) -> HTTPResponse:
        parsed_url = urlsplit(url)
        self.requests.append(_Request(method, parsed_url, body, headers))
        query = parse_qs(parsed_url.query, keep_blank_values=True)
        if method == "POST" and query == {"uploads": [""]}:
            return HTTPResponse(status=200, body=b"<InitiateMultipartUploadResult><UploadId>upload-1</UploadId></InitiateMultipartUploadResult>")
        if method == "POST" and query == {"uploadId": ["upload-1"]}:
            result = b"<CompleteMultipartUploadResult><Bucket>example-bucket</Bucket><Key>data.bin</Key><ETag>completed</ETag></CompleteMultipartUploadResult>"
            return HTTPResponse(status=200, body=result)
        if method == "PUT":
            return HTTPResponse(status=200, headers={"ETag": '"stored"'})
        raise AssertionError(f"Unexpected request {method} {url}")

    @ai_blackbox()
    def _assert_signed_header(self, request: _Request, name: str, expected_value: str) -> None:
        self.assertEqual(request.headers.get(name), expected_value)
        authorization = request.headers["Authorization"]
        signed_headers = authorization.split("SignedHeaders=", 1)[1].split(",", 1)[0].split(";")
        self.assertIn(name, signed_headers)

    @ai_blackbox()
    def _assert_single_put(self, scheme: str, body: bytes) -> _Request:
        self.assertEqual([(request.method, request.url.scheme, request.url.query) for request in self.requests], [("PUT", scheme, "")])
        request = self.requests[0]
        self.assertEqual(request.body, body)
        return request

    @ai_blackbox()
    def test_https_put_signs_content_md5_with_unsigned_payload_marker(self) -> None:
        bucket = self._make_bucket(secure=True)
        body = b"abc"

        bucket.put_object(_OBJECT_NAME, body)

        request = self._assert_single_put("https", body)
        self._assert_signed_header(request, _PAYLOAD_SHA256, "UNSIGNED-PAYLOAD")
        self._assert_signed_header(request, "content-md5", "kAFQmDzST7DWlj99KOF/cg==")

    @ai_blackbox()
    def test_http_put_signs_payload_sha256(self) -> None:
        bucket = self._make_bucket(secure=False)
        body = b"abc"

        bucket.put_object(_OBJECT_NAME, body)

        request = self._assert_single_put("http", body)
        self._assert_signed_header(request, _PAYLOAD_SHA256, sha256(body).hexdigest())

    @ai_blackbox()
    def test_https_multipart_signs_each_part_md5_and_initiates_before_eof(self) -> None:
        bucket = self._make_bucket(secure=True)
        first_part = b"a" * MIN_PART_SIZE
        last_part = b"last part"
        eof_at_initiation: list[bool] = []
        with _NonSeekableStream(first_part + last_part) as source:

            @ai_blackbox()
            def observe_initiation(pool: PoolManager, method: str, url: str, *, body: bytes | None, headers: HTTPHeaderDict, preload_content: bool) -> HTTPResponse:
                if method == "POST" and parse_qs(urlsplit(url).query, keep_blank_values=True) == {"uploads": [""]}:
                    eof_at_initiation.append(source.eof_observed)
                return self._respond(pool, method, url, body=body, headers=headers, preload_content=preload_content)

            self.transport.side_effect = observe_initiation
            bucket.put_object_stream(_OBJECT_NAME, source)

        self.assertEqual(eof_at_initiation, [False])
        self.assertEqual([request.method for request in self.requests], ["POST", "PUT", "PUT", "POST"])
        initiation, *part_requests, completion = self.requests
        self.assertEqual(parse_qs(initiation.url.query, keep_blank_values=True), {"uploads": [""]})
        self.assertEqual(parse_qs(completion.url.query), {"uploadId": ["upload-1"]})
        for request in self.requests:
            self.assertFalse(any(header.lower().startswith("x-amz-meta-") for header in request.headers))

        parts = {parse_qs(request.url.query)["partNumber"][0]: request for request in part_requests}
        self.assertEqual(set(parts), {"1", "2"})
        for number, body in (("1", first_part), ("2", last_part)):
            part = parts[number]
            self.assertEqual(part.body, body)
            content_md5 = b64encode(md5(body, usedforsecurity=False).digest()).decode("ascii")
            self._assert_signed_header(part, "content-md5", content_md5)
            self._assert_signed_header(part, _PAYLOAD_SHA256, "UNSIGNED-PAYLOAD")
