# Ground rules for the project (especially for Copilot and other AI tools, when generating code and tests):

## Project Overview
- **Domain**: Multi-language object storage abstraction library providing unified API for S3-compatible services (MinIO, AWS S3), filesystem, and in-memory backends
- **Architecture**: Interface-driven design (IBucket) with pluggable storage implementations across Python and Java runtimes
- **Performance**: Correctness > readability > speed;

## Environment & Test Setup
- **uv Environment**: `bucketbase` (Python 3.12+)
- **Working Directory**: Always `cd python/` before running tests
- **Test Framework**: unittest from stdlib ONLY; Don't use pytest, nose, etc.
