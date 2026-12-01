import os
import subprocess
import sys
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from textwrap import dedent
from threading import Thread
from typing import ClassVar, TypedDict
from unittest.mock import patch

from aicodesign import ai_blackbox
from typing_extensions import override

from bucketbase import AWSS3Bucket, S3BasedBucket
from bucketbase.minio_bucket import MinioBucket


@ai_blackbox()
class ProbeServer(HTTPServer):
    @ai_blackbox()
    def __init__(self, status: int, headers: dict[str, str]) -> None:
        super().__init__(("127.0.0.1", 0), ProbeHandler)
        self.status = status
        self.headers = headers
        self.requests: list[tuple[str, str, str | None, str | None]] = []

    @property
    @ai_blackbox()
    def url(self) -> str:
        return f"http://127.0.0.1:{self.server_port}"


@ai_blackbox()
class ProbeHandler(BaseHTTPRequestHandler):
    server: ProbeServer

    @ai_blackbox()
    def do_HEAD(self) -> None:
        self._record_request()
        self.send_response_only(self.server.status)
        for key, value in self.server.headers.items():
            self.send_header(key, value)
        self.end_headers()

    @ai_blackbox()
    def do_GET(self) -> None:
        self._record_request()
        location = b"<LocationConstraint>us-east-1</LocationConstraint>"
        self.send_response_only(200)
        self.send_header("Content-Length", str(len(location)))
        self.end_headers()
        self.wfile.write(location)

    @ai_blackbox()
    def _record_request(self) -> None:
        self.server.requests.append((self.command, self.path, self.headers.get("Authorization"), self.headers.get("X-Amz-Security-Token")))


@ai_blackbox()
class Credentials(TypedDict):
    access_key: str
    secret_key: str


@ai_blackbox()
class TestBucketBuilder(unittest.TestCase):
    _credentials: ClassVar[Credentials] = {"access_key": "test-access-key", "secret_key": "test-secret-key"}

    @override
    @ai_blackbox()
    def setUp(self) -> None:
        env = {"AWS_EC2_METADATA_DISABLED": "true", "AWS_CONFIG_FILE": os.devnull, "AWS_SHARED_CREDENTIALS_FILE": os.devnull, "NO_PROXY": "127.0.0.1"}
        env_patch = patch.dict(os.environ, env, clear=True)
        self.addCleanup(env_patch.stop)
        env_patch.start()

    @ai_blackbox()
    def _make_probe_server(self, status: int, headers: dict[str, str]) -> ProbeServer:
        server = ProbeServer(status, headers)
        self.addCleanup(server.server_close)
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        self.addCleanup(thread.join, 5)
        self.addCleanup(server.shutdown)
        return server

    @ai_blackbox()
    def _assert_subprocess_succeeds(self, source: str) -> None:
        completed = subprocess.run([sys.executable, "-c", dedent(source)], cwd=Path(__file__).resolve().parents[1], capture_output=True, text=True, timeout=15, check=False)
        self.assertEqual(completed.returncode, 0, completed.stdout + completed.stderr)

    @ai_blackbox()
    def test_public_imports_and_minio_leave_botocore_unloaded_until_aws_is_built(self) -> None:
        source = """
            import sys
            from importlib.util import find_spec

            assert find_spec("botocore") is not None
            import bucketbase
            assert "botocore" not in sys.modules

            from bucketbase import AWSS3Bucket
            from bucketbase.minio_bucket import MinioBucket
            assert "botocore" not in sys.modules
            exported = {}
            exec("from bucketbase import *", exported)
            assert exported["AWSS3Bucket"] is AWSS3Bucket
            assert "botocore" not in sys.modules

            credentials = {"access_key": "test-key", "secret_key": "test-secret"}
            minio = bucketbase.S3BasedBucket.build_s3_bucket("test-bucket", "https://minio.example.test", backend="minio", **credentials)
            assert isinstance(minio, MinioBucket)
            assert "botocore" not in sys.modules

            aws = bucketbase.S3BasedBucket.build_s3_bucket("test-bucket", "https://aws-s3.example.test", backend="s3", region="us-east-1", **credentials)
            assert isinstance(aws, AWSS3Bucket)
            assert "botocore" in sys.modules
        """
        self._assert_subprocess_succeeds(source)

    @ai_blackbox()
    def test_building_aws_without_botocore_explains_how_to_install_aws_extra(self) -> None:
        source = """
            import sys
            from collections.abc import Sequence
            from importlib.machinery import ModuleSpec, PathFinder
            from types import ModuleType

            from aicodesign import ai_blackbox

            @ai_blackbox()
            class WithoutBotocore(PathFinder):
                @classmethod
                @ai_blackbox()
                def find_spec(cls, fullname: str, path: Sequence[str] | None = None, target: ModuleType | None = None) -> ModuleSpec | None:
                    return None if fullname == "botocore" else super().find_spec(fullname, path, target)

            sys.meta_path[sys.meta_path.index(PathFinder)] = WithoutBotocore
            from bucketbase import AWSS3Bucket, S3BasedBucket
            assert AWSS3Bucket.__name__ == "AWSS3Bucket"

            try:
                S3BasedBucket.build_s3_bucket("test-bucket", backend="s3")
            except ImportError as error:
                assert "bucketbase[aws]" in str(error), error
            else:
                raise AssertionError("Expected an ImportError when Botocore is unavailable")
        """
        self._assert_subprocess_succeeds(source)

    @ai_blackbox()
    def test_default_aws_uses_sdk_environment_credentials_and_region(self) -> None:
        server = self._make_probe_server(200, {})
        os.environ.update(
            AWS_ACCESS_KEY_ID="test-env-key",
            AWS_SECRET_ACCESS_KEY="test-env-secret",
            AWS_SESSION_TOKEN="test-env-token",
            AWS_DEFAULT_REGION="eu-central-1",
            AWS_ENDPOINT_URL_S3=server.url,
        )

        bucket = S3BasedBucket.build_s3_bucket("test-bucket")
        exists = bucket.exists("report.csv")

        self.assertIsInstance(bucket, AWSS3Bucket)
        self.assertTrue(exists)
        [(method, path, authorization, token)] = server.requests
        self.assertEqual((method, path, token), ("HEAD", "/test-bucket/report.csv", "test-env-token"))
        self.assertIn("Credential=test-env-key/", authorization or "")
        self.assertIn("/eu-central-1/s3/aws4_request", authorization or "")

    @ai_blackbox()
    def test_aws_service_hostname_skips_probe(self) -> None:
        with patch("http.client.HTTPConnection.request", side_effect=AssertionError("AWS service host should skip probing")):
            bucket = S3BasedBucket.build_s3_bucket("test-bucket", "s3.dualstack.eu-central-1.amazonaws.com:443", **self._credentials)

        self.assertIsInstance(bucket, AWSS3Bucket)

    @ai_blackbox()
    def test_aws_lookalike_hostname_requires_discovery(self) -> None:
        probe_failure = OSError("test probe could not connect")
        with patch("http.client.HTTPConnection.request", side_effect=probe_failure) as request:
            with self.assertRaisesRegex(ValueError, "Could not identify backend") as failure:
                S3BasedBucket.build_s3_bucket("test-bucket", "https://s3.eu-central-1.amazonaws.com.example", **self._credentials)

        request.assert_called_once_with("HEAD", "/")
        self.assertIs(failure.exception.__cause__, probe_failure)

    @ai_blackbox()
    def test_minio_signatures_support_failover_endpoints(self) -> None:
        first = self._make_probe_server(403, {"Server": "MinIO"})
        second = self._make_probe_server(404, {"x-minio-deployment-id": "test-deployment"})

        bucket = S3BasedBucket.build_s3_bucket("test-bucket", f"{first.url}, {second.url}/", **self._credentials)

        self.assertIsInstance(bucket, MinioBucket)
        self.assertEqual(first.requests, [("HEAD", "/", None, None)])
        self.assertEqual(second.requests, [("HEAD", "/", None, None)])

    @ai_blackbox()
    def test_minio_signs_with_default_region_without_location_lookup(self) -> None:
        server = self._make_probe_server(200, {"Server": "MinIO"})

        bucket = S3BasedBucket.build_s3_bucket("test-bucket", server.url, **self._credentials)
        exists = bucket.exists("report.csv")

        self.assertTrue(exists)
        self.assertEqual([(method, path) for method, path, _, _ in server.requests], [("HEAD", "/"), ("HEAD", "/test-bucket/report.csv")])
        authorization = server.requests[1][2]
        self.assertIn("Credential=test-access-key/", authorization or "")
        self.assertIn("/us-east-1/s3/aws4_request", authorization or "")

    @ai_blackbox()
    def test_amazon_signature_selects_s3_and_preserves_custom_base_path(self) -> None:
        server = self._make_probe_server(200, {"Server": "AmazonS3"})

        bucket = S3BasedBucket.build_s3_bucket("test-bucket", f"{server.url}/storage", region="eu-west-1", session_token="test-custom-token", **self._credentials)
        exists = bucket.exists("report.csv")

        self.assertIsInstance(bucket, AWSS3Bucket)
        self.assertTrue(exists)
        [probe, (method, path, authorization, token)] = server.requests
        self.assertEqual(probe, ("HEAD", "/storage", None, None))
        self.assertEqual((method, path, token), ("HEAD", "/storage/test-bucket/report.csv", "test-custom-token"))
        self.assertIn("Credential=test-access-key/", authorization or "")
        self.assertIn("/eu-west-1/s3/aws4_request", authorization or "")

    @ai_blackbox()
    def test_unidentified_redirect_does_not_probe_its_target(self) -> None:
        destination = self._make_probe_server(200, {"Server": "AmazonS3"})
        source = self._make_probe_server(302, {"Location": destination.url})

        with self.assertRaisesRegex(ValueError, "Could not identify backend"):
            S3BasedBucket.build_s3_bucket("test-bucket", source.url, **self._credentials)

        self.assertEqual(source.requests, [("HEAD", "/", None, None)])
        self.assertEqual(destination.requests, [])

    @ai_blackbox()
    def test_explicit_backend_skips_probe_for_unidentified_endpoint(self) -> None:
        server = self._make_probe_server(200, {})

        minio = S3BasedBucket.build_s3_bucket("test-bucket", server.url, backend="minio", **self._credentials)
        s3 = S3BasedBucket.build_s3_bucket("test-bucket", server.url, backend="s3", **self._credentials)

        self.assertIsInstance(minio, MinioBucket)
        self.assertIsInstance(s3, AWSS3Bucket)
        self.assertEqual(server.requests, [])

    @ai_blackbox()
    def test_mixed_service_types_cannot_be_used_for_failover(self) -> None:
        minio = self._make_probe_server(403, {"Server": "MinIO"})
        s3 = self._make_probe_server(403, {"Server": "AmazonS3"})

        with self.assertRaisesRegex(ValueError, "Cannot combine MinIO and S3 endpoints"):
            S3BasedBucket.build_s3_bucket("test-bucket", f"{minio.url},{s3.url}", **self._credentials)

    @ai_blackbox()
    def test_multiple_s3_endpoints_cannot_be_used_for_failover(self) -> None:
        with self.assertRaisesRegex(ValueError, "S3 supports one endpoint"):
            S3BasedBucket.build_s3_bucket("test-bucket", "s3.amazonaws.com,s3.eu-central-1.amazonaws.com", **self._credentials)

    @ai_blackbox()
    def test_minio_failover_requires_shared_scheme(self) -> None:
        with self.assertRaisesRegex(ValueError, "same scheme"):
            S3BasedBucket.build_s3_bucket("test-bucket", "http://first.example,https://second.example", backend="minio", **self._credentials)

    @ai_blackbox()
    def test_custom_s3_does_not_fall_back_to_aws_credentials(self) -> None:
        os.environ.update(AWS_ACCESS_KEY_ID="test-env-key", AWS_SECRET_ACCESS_KEY="test-env-secret")

        with self.assertRaisesRegex(ValueError, "requires explicit access_key and secret_key"):
            S3BasedBucket.build_s3_bucket("test-bucket", "https://object-store.example", backend="s3")

    @ai_blackbox()
    def test_invalid_endpoints_are_rejected(self) -> None:
        for endpoint in ("", "localhost:abc", "https://localhost:65536", "ftp://localhost", "http://user:password@localhost", "https://localhost?", "https://localhost#x"):
            with self.subTest(endpoint=endpoint):
                with self.assertRaisesRegex(ValueError, "Provide a host"):
                    S3BasedBucket.build_s3_bucket("test-bucket", endpoint, **self._credentials)
