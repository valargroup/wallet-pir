"""Read-only status of the devnet's PIR services, on its private interface."""

import functools
import hashlib
import json
import subprocess
import sys
import urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

PROGRAMS = [
    Path("/opt/recovery-devnet/pir-publisher"),
    Path("/opt/recovery-devnet/pir-query-server"),
    Path("/opt/recovery-devnet/recovery-witness-probe"),
    Path("/opt/pir-devnet/pir-publisher"),
    Path("/opt/pir-devnet/pir-query-server"),
]
DATA = Path("/var/lib/pir-devnet")
# Bytes that Enhance stores for each note, and that transparent recovery stores for each block.
NOTE, BLOCK = 653, 48


@functools.lru_cache(maxsize=16)
def digest(path, changed):
    """A program's SHA-256, read again only when its modification time `changed` does."""
    with path.open("rb") as program:
        return hashlib.file_digest(program, "sha256").hexdigest()


def revision():
    """The commit every service runs, or nothing once a program was replaced by hand."""
    manifest = Path(__file__).with_name("pir-build.json")
    if not manifest.exists():
        return None
    build = json.loads(manifest.read_text())
    if any(digest(path, path.stat().st_mtime_ns) != build[path.name] for path in PROGRAMS):
        return None
    return build["commit"]


def summary(status, activation, commit):
    """Recovery Witness's own status, in the fields the admin page reads."""
    head = status.get("served") or {}
    return {
        "ready": status["ready"] is True and status.get("service") == "active",
        "state": status["state"],
        "service": status.get("service"),
        "updated": status["updated"],
        "generation": status.get("generation"),
        "source_height": status.get("source_height"),
        "replayed_height": status.get("replayed_height"),
        "activation_height": activation,
        "served_height": head.get("height"),
        "pools": {
            pool: {
                "ready": entry["ready"] is True,
                "state": entry["state"],
                "replayed_height": entry.get("replayed_height"),
                "served_height": (entry.get("served") or {}).get("height"),
            }
            for pool, entry in status.get("pools", {}).items()
        },
        "commit": commit,
    }


def ask(address):
    """A local service's JSON answer, or nothing while it has none."""
    try:
        with urllib.request.urlopen("http://127.0.0.1:" + address, timeout=0.5) as reply:
            return json.loads(reply.read(65536))
    except (OSError, ValueError):
        return {}


def stored(path, size):
    """How many entries of `size` bytes a first read has saved so far."""
    try:
        return (DATA / path).stat().st_size // size
    except OSError:
        return 0


def services(status):
    """What wallets get from each service beside Recovery Witness, asked the way they ask."""
    receiver = ask("19454/receiver/v1/inventory").get("end_height")
    waiting = ask("19454/status/v1/init").get("anchor_height")
    enhance = ask("19457/health").get("products", {}).get("enhance", {})
    transparent = [
        ask(port + "/health").get("ready") is True for port in ("19466", "19468")
    ]
    shards = ask("19464/transparent/v1/filters/shards").get("shards", [])
    history = max((shard["end_height"] for shard in shards), default=None)
    details = ask("19465/transparent/v1/txid/init").get("covered_through")
    return {
        "receiver": {"ready": receiver is not None, "height": receiver},
        "status": {"ready": waiting is not None, "height": waiting},
        "enhance": {
            "ready": enhance.get("ready") is True,
            "height": ask("19454/enhance/v1/init").get("anchor_height"),
            "read": stored("publisher/enhance/enhance/records.bin", NOTE),
            "of": status.get("published_notes"),
            "unit": "notes",
        },
        "transparent": {
            "ready": all(transparent),
            "height": min(history, details) if history and details else None,
            "read": stored("transparent/details/blocks.bin", BLOCK),
            "of": status.get("source_height"),
            "unit": "blocks",
        },
    }


class PrivateServer(HTTPServer):
    def verify_request(self, request, client_address):
        """Only the devnet server may ask."""
        return client_address[0] == self.peer


class Status(BaseHTTPRequestHandler):
    timeout = 4

    def do_GET(self):
        """Answers /status with every service's state, or 503 if it can't be read."""
        if self.path != "/status":
            self.send_error(404)
            return
        try:
            result = subprocess.check_output(
                ["/usr/local/bin/recovery-devnet", "status"], timeout=5
            )
            status = json.loads(result)
            data = summary(status, self.server.activation, revision())
            data["services"] = services(status)
        except (OSError, ValueError, TypeError, KeyError, subprocess.SubprocessError):
            self.send_error(503)
            return
        payload = json.dumps(data).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, *args):
        """Logs nothing, since the devnet server asks every few seconds."""
        pass


if __name__ == "__main__":
    bind, peer, activation = sys.argv[1:]
    with PrivateServer((bind, 19448), Status) as server:
        server.peer = peer
        server.activation = int(activation)
        server.serve_forever()
