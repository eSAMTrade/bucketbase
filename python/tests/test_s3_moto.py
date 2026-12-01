import os
from io import SEEK_END, BytesIO
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory
from typing import Any, ClassVar, Literal
from unittest import TestCase
from unittest.mock import patch
from uuid import uuid4

from aicodesign import ai_blackbox
from botocore.session import get_session
from moto.server import ThreadedMotoServer
from typing_extensions import override

from bucketbase import AWSS3Bucket, S3BasedBucket
from bucketbase.minio_bucket import MinioBucket

_Backend = Literal["minio", "s3"]
_ACCESS_KEY = "testing"
_SECRET_KEY = "testing"
_REGION = "us-east-1"
_MULTIPART_KEY = "multipart.bin"
_MULTIPART_TAIL = b"last part"


@ai_blackbox()
class TestS3Moto(TestCase):
    backends: ClassVar[tuple[_Backend, ...]] = ("minio", "s3")
    endpoint: ClassVar[str]
    admin: ClassVar[Any]

    @classmethod
    @override
    @ai_blackbox()
    def setUpClass(cls) -> None:
        env = {key: value for key, value in os.environ.items() if not key.startswith("AWS_")}
        env.update(AWS_CONFIG_FILE=os.devnull, AWS_SHARED_CREDENTIALS_FILE=os.devnull, AWS_EC2_METADATA_DISABLED="true", NO_PROXY="127.0.0.1", no_proxy="127.0.0.1")
        env_patch = patch.dict(os.environ, env, clear=True)
        env_patch.start()
        cls.addClassCleanup(env_patch.stop)
        server = ThreadedMotoServer(ip_address="127.0.0.1", port=0, verbose=False)
        server.start()
        cls.addClassCleanup(server.stop)
        host, port = server.get_host_and_port()
        cls.endpoint = f"http://{host}:{port}"
        cls.admin = get_session().create_client("s3", endpoint_url=cls.endpoint, region_name=_REGION, aws_access_key_id=_ACCESS_KEY, aws_secret_access_key=_SECRET_KEY)
        cls.addClassCleanup(cls.admin.close)

    @ai_blackbox()
    def _delete_bucket(self, name: str) -> None:
        pages = self.admin.get_paginator("list_objects_v2").paginate(Bucket=name)
        for page in pages:
            keys = [{"Key": item["Key"]} for item in page.get("Contents", [])]
            if keys:
                self.admin.delete_objects(Bucket=name, Delete={"Objects": keys, "Quiet": True})
        self.admin.delete_bucket(Bucket=name)

    @ai_blackbox()
    def _make_bucket(self, backend: _Backend) -> tuple[str, S3BasedBucket]:
        name = f"bucketbase-{backend}-{uuid4().hex}"
        self.admin.create_bucket(Bucket=name)
        self.addCleanup(self._delete_bucket, name)
        bucket = S3BasedBucket.build_s3_bucket(name, self.endpoint, backend=backend, region=_REGION, access_key=_ACCESS_KEY, secret_key=_SECRET_KEY)
        return name, bucket

    @ai_blackbox()
    def test_explicit_factory_creates_both_s3_based_implementations(self) -> None:
        for backend in self.backends:
            with self.subTest(backend=backend):
                _, bucket = self._make_bucket(backend)
                expected_type = MinioBucket if backend == "minio" else AWSS3Bucket

                self.assertIsInstance(bucket, expected_type)
                self.assertIsInstance(bucket, S3BasedBucket)

    @ai_blackbox()
    def test_put_get_list_and_remove_objects(self) -> None:
        for backend in self.backends:
            with self.subTest(backend=backend):
                _, bucket = self._make_bucket(backend)
                report = PurePosixPath("reports/summary.txt")
                archived_report = PurePosixPath("reports/archive/daily.txt")
                unrelated_report = PurePosixPath("other/summary.txt")
                bucket.put_object(report, b"summary")
                bucket.put_object(archived_report, b"daily")
                bucket.put_object(unrelated_report, b"unrelated")

                self.assertEqual(bucket.get_object(report), b"summary")
                self.assertEqual(bucket.get_size(report), len(b"summary"))
                self.assertEqual(set(bucket.list_objects("reports/")), {report, archived_report})
                listing = bucket.shallow_list_objects("reports/")
                self.assertEqual(list(listing.objects), [report])
                self.assertEqual(list(listing.prefixes), ["reports/archive/"])

                self.assertEqual(list(bucket.remove_objects([report, archived_report])), [])
                self.assertFalse(bucket.exists(report))
                self.assertEqual(list(bucket.list_objects()), [unrelated_report])

    @ai_blackbox()
    def test_missing_object_has_consistent_read_and_delete_behavior(self) -> None:
        for backend in self.backends:
            with self.subTest(backend=backend):
                _, bucket = self._make_bucket(backend)
                name = PurePosixPath("missing.bin")

                self.assertFalse(bucket.exists(name))
                with self.assertRaises(FileNotFoundError):
                    bucket.get_object(name)
                with self.assertRaises(FileNotFoundError):
                    bucket.get_size(name)
                self.assertEqual(list(bucket.remove_objects([name])), [])

    @ai_blackbox()
    def test_file_round_trip_replaces_existing_download(self) -> None:
        for backend in self.backends:
            with self.subTest(backend=backend), TemporaryDirectory() as directory:
                _, bucket = self._make_bucket(backend)
                source = Path(directory) / "source.bin"
                destination = Path(directory) / "destination.bin"
                body = b"file data\x00\xff"
                source.write_bytes(body)
                destination.write_bytes(b"old contents")

                bucket.fput_object("remote.bin", source)
                bucket.fget_object("remote.bin", destination)

                self.assertEqual(destination.read_bytes(), body)

    @ai_blackbox()
    def _assert_uploaded_multipart_contents(self, name: str, bucket: S3BasedBucket, body: bytes) -> None:
        uploaded = self.admin.head_object(Bucket=name, Key=_MULTIPART_KEY)
        self.assertTrue(uploaded["ETag"].endswith('-2"'), uploaded["ETag"])
        self.assertEqual(bucket.get_object(_MULTIPART_KEY), body)
        with bucket.get_object_stream(_MULTIPART_KEY) as stream:
            stream.seek(-(len(_MULTIPART_TAIL) + 3), SEEK_END)
            self.assertEqual(stream.read(), b"aaa" + _MULTIPART_TAIL)

    @ai_blackbox()
    def test_minio_streamed_multipart_upload_can_be_read_across_part_boundary(self) -> None:
        name, bucket = self._make_bucket("minio")
        body = b"a" * MinioBucket.DEFAULT_PART_SIZE + _MULTIPART_TAIL

        with BytesIO(body) as source:
            bucket.put_object_stream(_MULTIPART_KEY, source)

        self._assert_uploaded_multipart_contents(name, bucket, body)

    @ai_blackbox()
    def test_aws_reports_missing_confirmation_when_moto_completes_multipart_upload(self) -> None:
        name, bucket = self._make_bucket("s3")
        body = b"a" * AWSS3Bucket.DEFAULT_PART_SIZE + _MULTIPART_TAIL

        # Moto stores the completed object but omits ChecksumCRC32 from its completion response.
        with BytesIO(body) as source, self.assertRaisesRegex(OSError, r"S3 did not confirm the CRC32 for multipart\.bin: expected .+, received None"):
            bucket.put_object_stream(_MULTIPART_KEY, source)

        self._assert_uploaded_multipart_contents(name, bucket, body)
