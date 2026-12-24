"""A tiny S3-compatible server for the cov_a CLI tests (there is no S3 in the E2E stack).

Path-style requests only, which is what boto3 sends to a custom ``endpoint_url``:
``ListObjectsV2`` (with ``max-keys`` / ``continuation-token`` paging), ``GetObject``
and ``HeadBucket``, a 501 for ``PutObject``, and the ``NoSuchBucket`` / ``NoSuchKey``
errors. With ``write_only``, what credentials that may only write get: a 403 for
``HeadBucket``, and ``PutObject`` works. Signatures are not checked. Runs in a thread of
the test process; the CLI under test reaches it on 127.0.0.1.
"""

import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Dict, Iterator, List, Tuple
from urllib.parse import parse_qs, unquote, urlparse
from xml.sax.saxutils import escape

MODIFIED = "2026-01-01T00:00:00.000Z"


def _error(code: str, status: int) -> Tuple[int, bytes]:
    body = f"<?xml version='1.0' encoding='UTF-8'?><Error><Code>{code}</Code><Message>{code}</Message></Error>"
    return status, body.encode()


class S3Store:
    def __init__(self, buckets: Dict[str, Dict[str, bytes]], write_only: bool = False):
        self.buckets = buckets
        self.write_only = write_only
        self.requests: List[str] = []

    def list_objects(self, bucket: str, query: Dict[str, List[str]]) -> Tuple[int, bytes]:
        if bucket not in self.buckets:
            return _error("NoSuchBucket", 404)
        prefix = query.get("prefix", [""])[0]
        max_keys = int(query.get("max-keys", ["1000"])[0])
        start = int(query.get("continuation-token", ["0"])[0])
        keys = sorted(k for k in self.buckets[bucket] if k.startswith(prefix))
        page = keys[start : start + max_keys]
        truncated = start + max_keys < len(keys)
        contents = "".join(
            f"<Contents><Key>{escape(key)}</Key><LastModified>{MODIFIED}</LastModified>"
            f'<ETag>"e{i}"</ETag><Size>{len(self.buckets[bucket][key])}</Size>'
            "<StorageClass>STANDARD</StorageClass></Contents>"
            for i, key in enumerate(page)
        )
        token = f"<NextContinuationToken>{start + max_keys}</NextContinuationToken>"
        body = (
            "<?xml version='1.0' encoding='UTF-8'?>"
            '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
            f"<Name>{bucket}</Name><Prefix>{escape(prefix)}</Prefix><KeyCount>{len(page)}</KeyCount>"
            f"<MaxKeys>{max_keys}</MaxKeys><IsTruncated>{'true' if truncated else 'false'}</IsTruncated>"
            f"{token if truncated else ''}{contents}</ListBucketResult>"
        )
        return 200, body.encode()


def _handler(store: S3Store) -> type:
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: object) -> None:  # quiet
            pass

        def _parts(self) -> Tuple[str, str, Dict[str, List[str]]]:
            url = urlparse(self.path)
            bucket, _, key = url.path.lstrip("/").partition("/")
            return bucket, unquote(key), parse_qs(url.query)

        def _reply(self, status: int, body: bytes, content_type: str = "application/xml") -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("ETag", '"e"')
            self.send_header("Last-Modified", "Thu, 01 Jan 2026 00:00:00 GMT")
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)

        def do_HEAD(self) -> None:
            bucket, _, _ = self._parts()
            store.requests.append(f"HEAD {self.path}")
            found = 403 if store.write_only else 200
            self._reply(found if bucket in store.buckets else 404, b"")

        def do_PUT(self) -> None:
            bucket, key, _ = self._parts()
            body = self.rfile.read(int(self.headers["Content-Length"]))
            store.requests.append(f"PUT {self.path}")
            if store.write_only:
                store.buckets[bucket][key] = body
                self._reply(200, b"")
            else:
                self._reply(*_error("NotImplemented", 501))

        def do_GET(self) -> None:
            bucket, key, query = self._parts()
            store.requests.append(f"GET {self.path}")
            if not key:
                self._reply(*store.list_objects(bucket, query))
            elif bucket not in store.buckets:
                self._reply(*_error("NoSuchBucket", 404))
            elif key not in store.buckets[bucket]:
                self._reply(*_error("NoSuchKey", 404))
            else:
                self._reply(200, store.buckets[bucket][key], "application/octet-stream")

    return Handler


def serve(
    buckets: Dict[str, Dict[str, bytes]], write_only: bool = False
) -> Iterator[Tuple[str, S3Store]]:
    """Run the server for the duration of a fixture; yields (endpoint_url, store)."""
    store = S3Store(buckets, write_only)
    server = ThreadingHTTPServer(("127.0.0.1", 0), _handler(store))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_address[1]}", store
    finally:
        server.shutdown()
        server.server_close()
