from __future__ import annotations

import re
from contextlib import closing
from http.client import HTTPConnection, HTTPException, HTTPSConnection
from typing import Literal
from urllib.parse import SplitResult, urlsplit

from aicodesign import ai_blackbox

from bucketbase.ibucket import IBucket

# Backend imports are deferred to avoid loading optional SDKs and circular imports.
# pylint: disable=import-outside-toplevel,cyclic-import,duplicate-code


_AWS_S3_HOST = re.compile(r"(?:s3(?:-fips)?(?:\.dualstack)?\.|s3-)(?P<region>[a-z]{2}(?:-[a-z]+)+-\d+)\.amazonaws\.com(?:\.cn)?")


@ai_blackbox()
class S3BasedBucket(IBucket):
    """Base bucket interface for MinIO and Amazon S3 implementations."""

    @staticmethod
    @ai_blackbox()
    def build_s3_bucket(
        bucket_name: str,
        endpoint: str | None = None,
        *,
        backend: Literal["auto", "minio", "s3"] = "auto",
        region: str | None = None,
        access_key: str | None = None,
        secret_key: str | None = None,
        session_token: str | None = None,
        timeout: int = 5,
        conn_pool_size: int = 128,
    ) -> S3BasedBucket:
        """Build a client for an existing AWS S3 or MinIO bucket.

        Omit the endpoint to use the AWS SDK configuration and credential chain. Custom endpoints
        require explicit credentials and default to HTTPS when the scheme is omitted. Auto mode
        recognizes AWS service hosts and otherwise sends an unsigned HEAD to identify the backend.
        Set the backend explicitly if the endpoint obscures its identity. MinIO defaults to
        ``us-east-1`` and supports failover across endpoints that use the same scheme. Use
        ``backend="minio"`` to skip discovery when a failover endpoint is unavailable.
        """
        if backend not in {"auto", "minio", "s3"}:
            raise ValueError(f"Unsupported bucket backend {backend!r}")
        if timeout <= 0 or conn_pool_size <= 0:
            raise ValueError("timeout and conn_pool_size must be positive")
        if (access_key is None) != (secret_key is None) or access_key == "" or secret_key == "":
            raise ValueError("Provide both a non-empty access_key and secret_key")
        if session_token is not None and access_key is None:
            raise ValueError("session_token requires access_key and secret_key")

        endpoints = [] if endpoint is None else [S3BasedBucket._parse_endpoint(value.strip()) for value in endpoint.split(",")]
        detected = S3BasedBucket._select_backend(backend, endpoints, timeout)
        if detected == "minio":
            if access_key is None or secret_key is None:
                raise ValueError("MinIO requires explicit access_key and secret_key")
            if session_token is not None:
                raise ValueError("The MinIO client builder does not support session_token")
            return S3BasedBucket._build_minio_bucket(bucket_name, endpoints, access_key, secret_key, region, timeout, conn_pool_size)

        if len(endpoints) > 1:
            raise ValueError("S3 supports one endpoint")
        s3_endpoint = endpoints[0] if endpoints else None
        aws_region = None
        custom_endpoint = False
        if s3_endpoint is not None:
            aws_host, aws_region = S3BasedBucket._aws_s3_endpoint(s3_endpoint)
            custom_endpoint = not aws_host
            if custom_endpoint and access_key is None:
                raise ValueError("A custom S3 endpoint requires explicit access_key and secret_key")

        try:
            from botocore.config import Config
            from botocore.session import Session
        except ModuleNotFoundError as exc:
            if exc.name != "botocore":
                raise
            raise ModuleNotFoundError("The AWS S3 backend requires botocore. Install 'bucketbase[aws]'.", name=exc.name) from exc

        from bucketbase.aws_s3_bucket import AWSS3Bucket

        config = Config(connect_timeout=timeout, read_timeout=timeout, max_pool_connections=conn_pool_size, s3={"addressing_style": "path"} if custom_endpoint else None)
        client = Session().create_client(
            "s3",
            endpoint_url=s3_endpoint.geturl() if s3_endpoint is not None else None,
            region_name=region or aws_region,
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            aws_session_token=session_token,
            config=config,
        )
        return AWSS3Bucket(bucket_name, client)

    @staticmethod
    @ai_blackbox()
    def _parse_endpoint(value: str) -> SplitResult:
        try:
            endpoint = urlsplit(value if "://" in value else f"https://{value}")
            if not endpoint.hostname or endpoint.scheme not in {"http", "https"} or endpoint.netloc.endswith(":") or endpoint.port == 0 or endpoint.username is not None:
                raise ValueError
            if any(character in value for character in "?#\\") or any(character.isspace() or ord(character) < 32 or ord(character) == 127 for character in value):
                raise ValueError
        except ValueError:
            raise ValueError("Provide a host[:port] or an HTTP(S) endpoint URL without credentials, query, or fragment") from None
        return endpoint

    @staticmethod
    @ai_blackbox()
    def _aws_s3_endpoint(endpoint: SplitResult) -> tuple[bool, str | None]:
        if endpoint.path not in {"", "/"} or endpoint.port not in {None, 443 if endpoint.scheme == "https" else 80}:
            return False, None
        host = endpoint.hostname
        if host == "s3.amazonaws.com":
            return True, None
        match = _AWS_S3_HOST.fullmatch(host) if host is not None else None
        return (True, match.group("region")) if match is not None else (False, None)

    @staticmethod
    @ai_blackbox()
    def _select_backend(backend: Literal["auto", "minio", "s3"], endpoints: list[SplitResult], timeout: int) -> Literal["minio", "s3"]:
        if backend == "minio" and not endpoints:
            raise ValueError("MinIO requires an endpoint")
        if backend != "auto":
            return backend
        if not endpoints:
            return "s3"

        detected = {S3BasedBucket._detect_backend(endpoint, timeout) for endpoint in endpoints}
        if len(detected) != 1:
            raise ValueError("Cannot combine MinIO and S3 endpoints")
        return detected.pop()

    @staticmethod
    @ai_blackbox()
    def _detect_backend(endpoint: SplitResult, timeout: int) -> Literal["minio", "s3"]:
        aws_host, _ = S3BasedBucket._aws_s3_endpoint(endpoint)
        if aws_host:
            return "s3"

        connection_type = HTTPSConnection if endpoint.scheme == "https" else HTTPConnection
        error_message = f"Could not identify backend for {endpoint.netloc}; set backend='minio' or backend='s3' explicitly"
        try:
            with closing(connection_type(endpoint.netloc, timeout=timeout)) as connection:
                connection.request("HEAD", endpoint.path or "/")
                with connection.getresponse() as response:
                    server = response.getheader("Server", "").lower()
                    if server == "minio" or response.getheader("x-minio-deployment-id"):
                        return "minio"
                    if server == "amazons3":
                        return "s3"
        except (OSError, HTTPException) as exc:
            raise ValueError(error_message) from exc
        raise ValueError(error_message)

    @staticmethod
    @ai_blackbox()
    def _build_minio_bucket(  # pylint: disable=too-many-positional-arguments
        bucket_name: str, endpoints: list[SplitResult], access_key: str, secret_key: str, region: str | None, timeout: int, conn_pool_size: int
    ) -> S3BasedBucket:
        if any(endpoint.path not in {"", "/"} for endpoint in endpoints):
            raise ValueError("MinIO endpoints cannot include a path")
        schemes = {endpoint.scheme for endpoint in endpoints}
        if len(schemes) != 1:
            raise ValueError("MinIO endpoints must use the same scheme")

        from bucketbase.minio_bucket import MinioBucket, build_minio_client

        authorities = ",".join(endpoint.netloc for endpoint in endpoints)
        client = build_minio_client(authorities, access_key, secret_key, secure="https" in schemes, region=region or "us-east-1", timeout=timeout, conn_pool_size=conn_pool_size)
        return MinioBucket(bucket_name, client)
