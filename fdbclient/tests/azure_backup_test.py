"""Usage: python3 azure_backup_test.py FDBBACKUP [FDBCLIENT_TEST]. Requires openssl."""

import base64
import hashlib
import json
import os
import ssl
import subprocess
import sys
import tempfile
import threading
import xml.etree.ElementTree as ET
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlsplit
from xml.sax.saxutils import escape

OLD = "test-token-before-rotation"
NEW = "test-token-after-rotation"
MARKER = "opaque+/=%"
PROPERTY = "/test/team/data/one/properties/expired_end_version"


def md5(data):
    return base64.b64encode(hashlib.md5(data).digest()).decode()


def write_token(path, token):
    path.write_text(json.dumps({"accounts": {"azure@localhost": {"token": token}}}))


class AzureServer(ThreadingHTTPServer):
    request_queue_size = 128


class AzureHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True

    def log_request(self, code="-", size="-"):
        if int(code) >= 400 and code not in (401, 404, 416):
            super().log_request(code, size)

    def reply(self, status, body=b"", **headers):
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        for key, value in headers.items():
            self.send_header(key, value)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def writable(self, path):
        return (
            self.headers.get("Authorization") == f"Bearer {NEW}"
            and (
                path == "/test/team/backups/roundtrip"
                or path.startswith("/test/team/data/roundtrip/")
            )
            and ".." not in path.split("/")
        )

    def do_DELETE(self):
        path = unquote(self.path)
        if not self.writable(path):
            return self.reply(403)
        self.server.blocks.pop(path, None)
        removed = self.server.blobs.pop(path, None)
        self.reply(202 if removed is not None else 404)

    def do_PUT(self):
        url = urlsplit(self.path)
        path = unquote(url.path)
        query = parse_qs(url.query)
        data = self.rfile.read(int(self.headers["Content-Length"]))
        checksum = md5(data)
        if not self.writable(path):
            return self.reply(403)
        if self.headers.get("Content-MD5") != checksum:
            return self.reply(400)
        server = self.server
        with server.lock:
            if query.get("comp") == ["block"]:
                server.blocks.setdefault(path, {})[query["blockid"][0]] = data
            elif query.get("comp") == ["blocklist"]:
                ids = [node.text for node in ET.fromstring(data).findall("Latest")]
                blocks = server.blocks.get(path, {})
                if not ids or not all(i in blocks for i in ids):
                    return self.reply(400)
                server.blobs[path] = b"".join(blocks[i] for i in ids)
                server.blocks[path] = {i: blocks[i] for i in ids}
                # Lose the first successful multipart response. The client must
                # replay the exact list against already committed blocks.
                if len(ids) > 1 and server.dropped is None:
                    server.dropped = (path, data)
                    self.close_connection = True
                    return
                if server.dropped == (path, data):
                    server.replayed = True
            elif not query and self.headers.get("x-ms-blob-type") == "BlockBlob":
                server.blobs[path] = data
            else:
                return self.reply(400)
        self.reply(201, **{"Content-MD5": checksum})

    def do_HEAD(self):
        if self.headers.get("Authorization") != f"Bearer {NEW}":
            return self.reply(403)
        if self.path == "/test?restype=container":
            return self.reply(200)
        data = self.server.blobs.get(unquote(self.path))
        if data is None:
            return self.reply(404)
        self.reply(200, data)

    def read_blob(self, path):
        if self.headers.get("Authorization") != f"Bearer {NEW}":
            return self.reply(403)
        data = self.server.blobs.get(path)
        if data is None:
            return self.reply(404)
        if (
            not self.headers.get("Range", "").startswith("bytes=")
            or self.headers.get("x-ms-range-get-content-md5") != "true"
        ):
            return self.reply(400)
        start, end = map(int, self.headers["Range"][6:].split("-"))
        if start >= len(data):
            return self.reply(416)
        if end - start >= 4 * 1024 * 1024:
            return self.reply(400)
        end = min(end, len(data) - 1)
        body = data[start : end + 1]
        self.reply(
            206,
            body,
            **{
                "Content-Range": f"bytes {start}-{end}/{len(data)}",
                "Content-MD5": md5(body),
                "ETag": '"etag"',
            },
        )

    def do_GET(self):
        url = urlsplit(self.path)
        query = parse_qs(url.query)
        if url.path != "/test":
            return self.read_blob(unquote(url.path))
        if (
            query.get("restype") != ["container"]
            or query.get("comp") != ["list"]
            or not self.headers.get("x-ms-version")
        ):
            return self.reply(400)

        prefix = query["prefix"][0]
        marker = query.get("marker", [""])[0]
        auth = self.headers.get("Authorization")
        blob, next_marker = "", ""
        if prefix == "team/backups/":
            self.server.requests.append((self.client_address, marker, auth))
            if not marker:
                name, next_marker = "one", MARKER
            elif marker == MARKER and auth == f"Bearer {OLD}":
                # Rotate while the connection remains reusable. The retry must reload
                # credentials even if no new TLS handshake occurs.
                write_token(self.server.credentials, NEW)
                return self.reply(401)
            elif marker == MARKER and auth == f"Bearer {NEW}":
                name = "two"
            else:
                return self.reply(400)
            blob = (
                f"<Blob><Name>{prefix}{name}</Name><Properties>"
                "<Content-Length>0</Content-Length></Properties></Blob>"
            )
        elif not prefix.startswith("team/data/") or auth != f"Bearer {NEW}":
            return self.reply(403)
        else:
            blob = "".join(
                f"<Blob><Name>{escape(path[len('/test/'):])}</Name><Properties>"
                f"<Content-Length>{len(data)}</Content-Length></Properties></Blob>"
                for path, data in sorted(self.server.blobs.copy().items())
                if path.startswith("/test/" + prefix)
            )
        self.reply(
            200,
            (
                f"<EnumerationResults><Blobs>{blob}</Blobs>"
                f"<NextMarker>{next_marker}</NextMarker></EnumerationResults>"
            ).encode(),
        )


def roundtrip(binary, server, cert, env):
    url = (
        f"blobstore://localhost:{server.server_port}/roundtrip"
        "?bucket=test&provider=azure&prefix=team&minps=262144"
    )
    baseline = server.blobs.copy()
    result = subprocess.run(
        [binary, "--seed", "42", "-f", "/backup/containers/url"],
        env=dict(
            env,
            FDB_TEST_BACKUP_URL=url,
            FDB_TLS_CA_FILE=str(cert),
            FDB_BLOB_CREDENTIALS=str(server.credentials),
        ),
        capture_output=True,
        text=True,
        timeout=180,
    )
    output = result.stdout + result.stderr
    assert NEW not in output
    assert result.returncode == 0 and "PASSED." in output, output
    assert server.replayed, "Expected a multipart commit to be retried"
    assert (
        server.blobs == baseline and not server.blocks
    ), "Unexpected remaining objects"


def run(binary, directory, client_test=None):
    cert, key = directory / "cert.pem", directory / "key.pem"
    subprocess.run(
        [
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "1",
            "-subj",
            "/CN=localhost",
            "-addext",
            "subjectAltName=DNS:localhost",
            "-keyout",
            key,
            "-out",
            cert,
        ],
        check=True,
        stderr=subprocess.DEVNULL,
    )
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(cert, key)
    with AzureServer(("127.0.0.1", 0), AzureHandler) as server:
        server.socket = context.wrap_socket(
            server.socket, server_side=True, do_handshake_on_connect=False
        )
        server.requests = []
        server.blobs = {PROPERTY: b"42", "/test/team/backups/one": b""}
        server.lock = threading.Lock()
        server.blocks = {}
        server.dropped = None
        server.replayed = False
        env = {k: v for k, v in os.environ.items() if not k.startswith("FDB_")}
        server.credentials = directory / "credentials.json"
        write_token(server.credentials, OLD)

        def backup(*args):
            result = subprocess.run(
                [
                    binary,
                    *args,
                    "--tls-ca-file",
                    cert,
                    "--blob-credentials",
                    server.credentials,
                    "--knob_http_verbose_level=3",
                    "--log",
                    "--logdir",
                    directory,
                ],
                env=env,
                capture_output=True,
                text=True,
                timeout=30,
            )
            output = result.stdout + result.stderr
            assert OLD not in output and NEW not in output
            assert result.returncode == 0, output
            return result.stdout

        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            base = (
                f"blobstore://localhost:{server.server_port}/"
                "?provider=azure&bucket=test&prefix=team&eoic=1"
            )
            listed = backup("list", "-b", base)
            urls = [s for s in listed.splitlines() if s.startswith("blobstore://")]
            assert [urlsplit(u).path for u in urls] == ["/one", "/two"], listed
            peer = server.requests[0][0]
            assert server.requests == [
                (peer, "", f"Bearer {OLD}"),
                (peer, MARKER, f"Bearer {OLD}"),
                (peer, MARKER, f"Bearer {NEW}"),
            ], server.requests
            described = backup("describe", "-d", urls[0])
            assert "ExpiredEndVersion: 42" in " ".join(described.split()), described
            if client_test:
                roundtrip(client_test, server, cert, env)
            for log in directory.glob("trace.*"):
                data = log.read_bytes()
                assert OLD.encode() not in data and NEW.encode() not in data
        finally:
            server.shutdown()
            thread.join()


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        run(sys.argv[1], Path(tmp), *sys.argv[2:])
