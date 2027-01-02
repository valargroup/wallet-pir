"""Rewind a pretend chain and check what the watcher does."""
import json
import os
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from unittest.mock import patch

import reset_watch

# Writes down each call, and whether the tables were still there at that time.
SYSTEMCTL = """#!/bin/sh
[ -e "$DATA/state.json" ] && there=tables || there=empty
echo "$1 $there" >> "$CALLS"
"""


class Node(BaseHTTPRequestHandler):
    """Answers every call with `height`, or fails while it is unset."""
    height = None

    def do_POST(self):
        # Closing a connection with an unread request resets it, and the reply can get lost.
        self.rfile.read(int(self.headers["Content-Length"]))
        self.send_response(200 if self.height else 502)
        self.end_headers()
        self.wfile.write(json.dumps({"result": self.height}).encode() if self.height else b"down")

    def log_message(self, *_):
        pass


class ResetTests(unittest.TestCase):
    def setUp(self):
        """Starts a node and puts a stand-in for systemctl first in the path."""
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        root = Path(folder.name)
        self.data, self.calls = root / "data", root / "calls"
        (root / "systemctl").write_text(SYSTEMCTL)
        (root / "systemctl").chmod(0o755)
        env = {"PATH": f"{root}:{os.environ['PATH']}", "DATA": str(self.data), "CALLS": str(self.calls)}
        patcher = patch.dict(os.environ, env)
        patcher.start()
        self.addCleanup(patcher.stop)
        node = HTTPServer(("127.0.0.1", 0), Node)
        threading.Thread(target=node.serve_forever, daemon=True).start()
        self.addCleanup(node.server_close)
        self.addCleanup(node.shutdown)
        self.url = f"http://127.0.0.1:{node.server_port}/"

    def publish(self, active):
        """Leaves the tables of a publisher, `active` being the payment ones."""
        (self.data / "objects").mkdir(parents=True, exist_ok=True)
        (self.data / "state.json").write_text(json.dumps({"discovery": {"active": active}}))

    def changes(self, height):
        """What the watcher does while the node is at `height`."""
        self.calls.write_text("")
        with patch.object(Node, "height", height):
            reset_watch.check(self.url, self.data)
        return self.calls.read_text().splitlines()

    def test_only_a_reset_clears_the_tables(self):
        self.assertEqual(self.changes(4_795_300), [], "nothing to clear yet")
        self.publish(None)
        self.assertEqual(self.changes(4_795_300), [], "no payment tables yet")
        self.publish({"map": {"anchor_height": 4_799_695}})
        self.assertEqual(self.changes(4_799_697), [], "the chain goes on")
        self.assertEqual(self.changes(4_799_690), [], "a short reorg")
        self.assertEqual(self.changes(None), [], "the node is away")
        self.assertTrue((self.data / "state.json").exists())
        # The reset of 2027-01-01.
        self.assertEqual(self.changes(4_795_300), ["stop tables", "start empty"])
        self.assertFalse(self.data.exists())
        self.publish({"map": {"anchor_height": 4_795_298}})
        self.assertEqual(self.changes(4_795_301), [], "the new chain goes on")

    def test_an_interrupted_reset_goes_on(self):
        self.publish({"map": {"anchor_height": 4_799_695}})
        with patch.object(reset_watch.subprocess, "run", side_effect=[None, InterruptedError]):
            with self.assertRaises(InterruptedError):
                self.changes(4_795_300)
        self.assertEqual(self.changes(4_795_300), ["start empty"])
        self.assertEqual(self.changes(4_795_301), [], "done")


if __name__ == "__main__":
    unittest.main()
