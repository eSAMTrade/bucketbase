# BucketBase

BucketBase offers a comprehensive suite of base classes tailored for abstracting object storage solutions. It's designed to facilitate seamless integration with
different storage backends, including S3-compatible services (like Minio), in-memory storage for testing, and file-based storage for local development and
caching purposes. This flexibility makes it an ideal choice for projects that require a unified API for object storage across various environments.

## Features

- **S3 Compatible Storage Support:** Use with any S3-compatible storage service like Minio, AWS S3, etc.
- **In-memory Storage:** Perfect for testing purposes, avoiding the need for an actual object storage service.
- **File Storage:** Ideal for local development and caching, simulating an object storage interface with local file system.
- **Extensible:** Implement the `IBucket` interface to support additional storage backends.
- **Synchronized Storage:** Built-in support for synchronized, append-only storage operations.

## Installation

Install BucketBase using pip:

```bash
pip install bucketbase
```

PyPi home page: [https://pypi.org/project/bucketbase/](https://pypi.org/project/bucketbase/)

For `AWSS3Bucket`, the optional `[aws]` extra, and endpoint detection, see [Using Amazon S3](python/README.py.md#using-amazon-s3).

## Quick Start

To get started with BucketBase, first import the storage class you wish to use:

```python
from bucketbase.memory_bucket import MemoryBucket
from bucketbase.fs_bucket import FSBucket, AppendOnlyFSBucket
```

### Using Memory Storage

Memory storage is useful for tests or development environments where no persistence is required.

```python
bucket = MemoryBucket()
bucket.put_object("test.txt", "Hello, World!")
print(bucket.get_object("test.txt"))  # Outputs: b'Hello, World!'
```

### Using File Storage

File storage is useful for local development and caching.

```python
bucket = FSBucket("/path/to/storage")
bucket.put_object("hello.txt", "Hello, File Storage!")
print(bucket.get_object("hello.txt"))  # Outputs: b'Hello, File Storage!'
```

### Using Minio (S3 Compatible Storage)

Install `bucketbase[minio]` and use an existing bucket on a reachable MinIO server. The minimum supported `minio-py` version is 7.2.20. This example uses local HTTP.

```python
from bucketbase.minio_bucket import MinioBucket, build_minio_client

minio_client = build_minio_client("localhost:9000", access_key="minioadmin", secret_key="minioadmin", secure=False)
bucket = MinioBucket("example-bucket", minio_client)
bucket.put_object("greet.txt", "Hello, Minio!")
print(bucket.get_object("greet.txt"))  # Outputs: b'Hello, Minio!'
```

#### Upload integrity with MinioBucket

`MinioBucket` delegates uploads to `minio-py`. For authenticated uploads, `minio-py` 7.2.20 calculates a digest of the bytes in each request before it sends them.
The protocol of the connection **from the client** determines which digest it sends. [SDK source](https://github.com/minio/minio-py/blob/7.2.20/minio/api.py#L214-L247)

| Client connection | Digest sent for `PutObject` and each `UploadPart` |
| --- | --- |
| HTTPS | `Content-MD5` contains the Base64-encoded MD5 digest. `x-amz-content-sha256` contains `UNSIGNED-PAYLOAD`. |
| HTTP | `x-amz-content-sha256` contains the SHA-256 digest in hex and binds it to the AWS Signature Version 4 (SigV4) signature. The SDK adds no automatic `Content-MD5`. |

For `put_object_stream`, BucketBase passes a part size of 16 MiB by default. Suppose the stream contains 37 MiB. Once the SDK reads 16 MiB plus one byte, it can send
the first part. It sends parts of 16, 16, and 5 MiB, each with its own digest. During a single upload attempt, the SDK reads the source once and can start sending before
the stream ends. BucketBase adds no temporary file or whole-object hash pass. [Multipart flow in the SDK](https://github.com/minio/minio-py/blob/7.2.20/minio/api.py#L1926-L1989)

The SDK sends the digest. Whether the **storage server** rejects a mismatch depends on the server and operation:

- **MinIO.** The server validates the supplied `Content-MD5` or signed SHA-256 when it reads the upload body. If Nginx terminates HTTPS and forwards the request over
  HTTP, it must preserve the signed host, path, query parameters, and headers. MinIO then checks the received bytes against the client's `Content-MD5`, which covers
  accidental byte changes across both connections. [MinIO upload validation](https://github.com/minio/minio/blob/master/cmd/object-handlers.go#L1825-L2000),
  [MinIO part validation](https://github.com/minio/minio/blob/master/cmd/object-multipart-handlers.go#L615-L773),
  [Nginx request headers](https://nginx.org/en/docs/http/ngx_http_proxy_module.html#proxy_set_header)
- **Amazon S3.** General purpose buckets validate `Content-MD5` on `PutObject`. AWS also documents the use of `Content-MD5` on HTTPS uploads, including `UploadPart`,
  when payload signing is disabled. S3 Express directory buckets do not support this header. [PutObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html),
  [UploadPart](https://docs.aws.amazon.com/AmazonS3/latest/API/API_UploadPart.html),
  [AWS CLI payload signing](https://docs.aws.amazon.com/cli/latest/topic/s3-config.html#payload-signing-enabled)
- **Backblaze B2.** Its S3 API accepts only HTTPS, so the client sends `Content-MD5`. The public upload references do not specify digest mismatch behavior for
  both operations. End-to-end rejection of a wrong digest on B2 is unverified. [B2 S3 API](https://www.backblaze.com/apidocs/introduction-to-the-s3-compatible-api),
  [B2 Put Object](https://www.backblaze.com/apidocs/s3-put-object), [B2 Upload Part](https://www.backblaze.com/apidocs/s3-upload-part)

When the server validates the supplied digest, it rejects a mismatch during upload without a follow-up `HEAD` or download. At multipart completion, `MinioBucket` supplies
no separate digest of the assembled object. Upload validation does not check for later changes to stored bytes, and hashes do not encrypt an HTTP connection. For explicit
validation of the assembled object at multipart completion, see [Using Amazon S3](python/README.py.md#using-amazon-s3).

With multiple endpoints, `MultiMinio` does not rewind an input stream before retrying. A checksum covers the bytes read and sent in that request, which may be only the
remainder of the source after a failed attempt. Use a single endpoint for stream uploads if the caller needs to control retries from a fresh or rewound source.

### Copy and Move objects by Prefix

Using the `bucket` and `minio_client` from the MinIO example, copy or move objects to another existing bucket by prefix.

```python
dest_bucket = MinioBucket("new-bucket", minio_client)

bucket.copy_prefix(dst_bucket=dest_bucket, src_prefix="greet.", dst_prefix="copy_dir/")
bucket.move_prefix(dst_bucket=dest_bucket, src_prefix="greet.", dst_prefix="move_dir/")
```

### Using Synchronized Append-Only Storage

For scenarios requiring thread-safe or process-safe operations, especially when implementing caching mechanisms, you can use the synchronized append-only storage functionality:

```python
from bucketbase.fs_bucket import AppendOnlyFSBucket

# Create a synchronized, append-only bucket
bucket = AppendOnlyFSBucket("/path/to/cache")

# Operations are thread-safe and append-only
bucket.put_object("data.txt", "Hello, World!")  # Works first time
bucket.put_object("data.txt", "New content")  # Raises UnsupportedOperation - can't modify existing files
```

Key characteristics of synchronized append-only storage:

- Thread-safe and process-safe operations
- Objects cannot be modified once created
- Deletion operations are not supported
- Ideal for implementing caching mechanisms
- Prevents race conditions in multi-process environments

## Advanced Usage

For advanced usage, including error handling, listing objects, and more, refer to the IBucket interface and the specific implementation you are using. Each
storage option may have additional methods and features tailored to its backend.

## Contributing

Contributions are welcome! If you'd like to contribute, please fork the repository and use a feature branch. Pull requests are warmly welcome.

## Licensing

The code in this project is licensed under MIT license.

### Changelog

##### 1.4.8

- Fixed GC related BUG in AsyncObjectWriter reproducible when AsyncObjectWriter context is not entered.
- Credits to [Maxim Morari](https://github.com/MorariMaxim) for the BUG report.

##### 1.4.7

- Added important feature to AsyncObjectWriter to properly work with the file-objects like ArrowSink that is not aware of the finalization semantics.
    - for these purpose the bucketbase.utils.NonClosingStream was added
- Credits to [Alexandru Maximciuc](https://github.com/amaximciuc) for the feature request and to [Maxim Morari](https://github.com/MorariMaxim) for the implementation.

##### 1.4.0

- Added IBucket.get_size()
- FSBucket now creates a temp dir in the root dir, and uses it for temp files and locks, and ensures it's not listed in the object listings
- atomic FSBucket.put_object() by storing initially in a temp file (in the same root dir), and renaming it atomically
- prefix validations

##### 1.3.2

- Added minio extra dependency to work with pip

##### 1.3.1

- Fix bug in MinioObjectStream returned by MinioBucket.get_object_stream()

##### 1.3.0

- Added streaming capability: IBucket.put_object_stream() & IBucket.get_object_stream()

##### 1.2.4

- Added Windows Long name error handling in MinioBucket.fget_object()

##### 1.2.3

- Fixed corner-case where IBucket.copy_prefix copies to root
- Renamed arg dest_bucket -> dst_bucket

##### 1.2.2

- Added FSBucket.get_root()

##### 1.2.1

- Added IBucket.copy_prefix() & IBucket.move_prefix()
- minor refactoring and default params

##### 1.2.0 (breaking changes)

- rename all IBucket method args: object_name -> name
- rename args: list_of_objects -> names

##### 1.1.0 (breaking changes)

- IBucket rename: get_object_content() -> get_object()
- IBucket.fput_object() rename arg: destination -> file_path

##### 1.0.1

- Added ShallowListing to __init__.py

---
This README.md provides a general overview of BucketBase, instructions for installation, a quick start guide for using its various storage options, and an
invitation for contributions. It's structured to be informative and straightforward, allowing users to quickly get started with the project.
