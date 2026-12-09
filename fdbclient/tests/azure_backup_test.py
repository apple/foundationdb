"""Run with python3 azure_backup_test.py /path/to/fdbbackup. Requires openssl."""

import json
import os
import ssl
import subprocess
import sys
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

OLD = "test-token-before-rotation"
NEW = "test-token-after-rotation"
MARKER = "opaque+/=%"
PROPERTY = "/test/team/data/one/properties/expired_end_version"


def write_token(path, token):
    path.write_text(json.dumps({"accounts": {"azure@localhost": {"token": token}}}))


class AzureHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def reply(self, status, body=b""):
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        if status == 206:
            self.send_header("Content-Range", "bytes 0-1/2")
            self.send_header("Content-MD5", "odDG6D8CcyfYRhBj9KxYpg==")
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def do_HEAD(self):
        if self.headers.get("Authorization") != f"Bearer {NEW}":
            return self.reply(403)
        if self.path == PROPERTY:
            return self.reply(200, b"42")
        self.reply(200 if self.path == "/test/team/backups/one" else 404)

    def do_GET(self):
        if self.path == PROPERTY:
            if (
                self.headers.get("Authorization") != f"Bearer {NEW}"
                or not self.headers.get("Range", "").startswith("bytes=0-")
                or self.headers.get("x-ms-range-get-content-md5") != "true"
            ):
                return self.reply(400)
            return self.reply(206, b"42")
        url = urlsplit(self.path)
        query = parse_qs(url.query)
        if (
            url.path != "/test"
            or query.get("restype") != ["container"]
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
        elif not prefix.startswith("team/data/one/") or auth != f"Bearer {NEW}":
            return self.reply(403)
        self.reply(
            200,
            (
                f"<EnumerationResults><Blobs>{blob}</Blobs>"
                f"<NextMarker>{next_marker}</NextMarker></EnumerationResults>"
            ).encode(),
        )


def run(binary, directory):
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
    with ThreadingHTTPServer(("127.0.0.1", 0), AzureHandler) as server:
        server.socket = context.wrap_socket(server.socket, server_side=True)
        server.requests = []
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
                    "--log",
                    "--logdir",
                    directory,
                ],
                env={k: v for k, v in os.environ.items() if not k.startswith("FDB_")},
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
            for log in directory.glob("trace.*"):
                data = log.read_bytes()
                assert OLD.encode() not in data and NEW.encode() not in data
        finally:
            server.shutdown()
            thread.join()


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        run(sys.argv[1], Path(tmp))
