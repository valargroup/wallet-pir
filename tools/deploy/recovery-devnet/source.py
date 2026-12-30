"""Expose only public block reads from the active devnet validator over private TLS."""
import base64
import hmac
import http.client
import json
import os
import pwd
import re
import ssl
import subprocess
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

STATUS = Path("/run/nu9-bridge/status.json")
CONFIG = Path("/etc/recovery-source")


def allowed(method, args):
    if method == "getblockcount":
        return args == []
    if method == "getblockhash":
        return len(args) == 1 and type(args[0]) is int and 0 <= args[0] < 2**32
    return (method == "getblock" and len(args) == 2 and isinstance(args[0], str)
            and re.fullmatch(r"[0-9]{1,10}|[a-f0-9]{64}", args[0]) is not None
            and type(args[1]) is int and args[1] in (0, 1))


class Source(ThreadingHTTPServer):
    def verify_request(self, request, address):
        return address[0] == self.peer

    def finish_request(self, request, client_address):
        request.settimeout(15)
        with self.context.wrap_socket(request, server_side=True) as stream:
            super().finish_request(stream, client_address)

    def current(self):
        return self.active.read_text().strip() == self.generation

    def service_actions(self):
        # A restart joins the replacement validator's network namespace.
        if not self.current():
            raise SystemExit(0)


class Blocks(BaseHTTPRequestHandler):
    disable_nagle_algorithm = True
    protocol_version = "HTTP/1.1"

    def setup(self):
        super().setup()
        self.rpc = http.client.HTTPConnection(self.server.node.url.removeprefix("http://"), timeout=12)

    def finish(self):
        self.rpc.close()
        super().finish()

    def log_message(self, *args):
        pass

    def do_GET(self):
        if self.path != "/checkpoints" or not hmac.compare_digest(
                self.headers.get("Authorization", ""), self.server.auth):
            return self.send_error(403)
        tips = {}
        for name in ("after-nu9", "before-nu9", "caught-up"):
            path = self.server.active.parent / "saves" / name / "checkpoint.json"
            try:
                tip = json.loads(path.read_text())["tip"]
                tips[name] = {"height": int(tip["height"]), "hash": tip["hash"]}
            except (OSError, KeyError, TypeError, ValueError):
                continue
        if not self.server.current():
            return self.send_error(503)
        self.send_json(json.dumps(tips).encode())

    def do_POST(self):
        try:
            if self.path != "/" or not hmac.compare_digest(
                    self.headers.get("Authorization", ""), self.server.auth):
                return self.send_error(403)
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= 2048 or "Transfer-Encoding" in self.headers:
                return self.send_error(400)
            call = json.loads(self.rfile.read(length))
            method, args = call["method"], call.get("params", [])
            if not isinstance(args, list) or not allowed(method, args):
                return self.send_error(403)
            if not self.server.current():
                return self.send_error(503)
            # Reuse a validator connection for each publisher connection. Construct
            # the request here so the caller cannot supply headers or batch calls.
            headers = {"Content-Type": "application/json"}
            if self.server.node.cookie:
                token = self.server.node.cookie.read_bytes().strip()
                headers["Authorization"] = "Basic " + base64.b64encode(token).decode()
            payload = json.dumps(dict(jsonrpc="2.0", id=call["id"], method=method, params=args))
            self.rpc.request("POST", "/", payload, headers)
            reply = self.rpc.getresponse()
            data = reply.read()
            if reply.status != 200 or not self.server.current():
                return self.send_error(503)
        except (OSError, http.client.HTTPException, KeyError, ValueError, TypeError, AttributeError):
            return self.send_error(503)
        self.send_json(data)

    def send_json(self, data):
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("X-Generation", self.server.generation)
        self.end_headers()
        self.wfile.write(data)


def serve():
    settings = json.loads((CONFIG / "source.json").read_text())
    generation = json.loads(STATUS.read_text())["generation"]
    if not re.fullmatch("[a-zA-Z0-9_-]{1,80}", generation):
        raise ValueError("Invalid generation")
    pid = int(subprocess.check_output([
        "systemctl", "show", "--value", "-p", "MainPID", f"nu9-bridge@{generation}.service"
    ]))
    if pid <= 1:
        raise RuntimeError("No active bridge")
    # Bind on the VPC first. Only outgoing requests use the private network namespace.
    account = pwd.getpwnam("nu9-fork")
    with Source((settings["bind"], 19446), Blocks) as server:
        server.generation = generation
        server.peer = settings["peer"]
        server.context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        server.context.load_cert_chain(CONFIG / "rpc.crt", CONFIG / "rpc.key")
        server.auth = "Bearer " + (CONFIG / "access").read_text().strip()
        with open(f"/proc/{pid}/ns/net", "rb") as namespace:
            os.setns(namespace.fileno(), os.CLONE_NEWNET)
        os.setgroups([])
        os.setgid(account.pw_gid)
        os.setuid(account.pw_uid)
        sys.path.extend(["/opt/nu9/site", "/opt/nu9/run1"])
        from bridge import ROOT, rpc_node

        server.active = ROOT / "current"
        path = ROOT / generation
        network = json.loads((path / "ready.json").read_text())["network"]
        server.node = rpc_node(path / "validator", network)
        if server.current():
            server.serve_forever()


if __name__ == "__main__":
    serve()
