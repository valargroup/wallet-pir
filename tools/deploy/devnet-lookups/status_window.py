"""Clears Status's saved blocks when a devnet reset goes back further than it remembers.

Status keeps its newest 4,096 blocks. After a deeper rewind it has no block left to
compare with the node, takes the node for one that is catching up, and waits. Without
its saved blocks it reads the newest 4,096 again from the new chain."""
import json
import shutil
import subprocess
import sys
import time
import urllib.request

WINDOW = 4096
CALL = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "getblockcount", "params": []}).encode()


def tip(node):
    """The node's newest height, or nothing while it can't answer."""
    try:
        call = urllib.request.Request(node, CALL, {"Content-Type": "application/json"})
        with urllib.request.urlopen(call, timeout=10) as reply:
            return json.load(reply)["result"]
    except (OSError, ValueError, KeyError):
        return None


if __name__ == "__main__":
    node, saved, unit = sys.argv[1:]
    highest = 0
    while True:
        height = tip(node)
        if height is not None:
            if height <= highest - WINDOW:
                print(f"chain went from {highest} back to {height}, clearing {saved}", flush=True)
                subprocess.run(["systemctl", "stop", unit], check=True)
                shutil.rmtree(saved, ignore_errors=True)
                subprocess.run(["systemctl", "start", unit], check=True)
                highest = height
            highest = max(highest, height)
        time.sleep(5)
