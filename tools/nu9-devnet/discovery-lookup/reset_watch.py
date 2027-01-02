"""Makes payment discovery start over when the NU9 devnet is reset.

python3 reset_watch.py <node url> <data folder>

The publisher never changes a span it has published as final. That protects production, but
after a reset the devnet's first span holds other payments, so the publisher refuses its own
new tables and wallets get errors until the old data is gone. Everything in the folder comes
from the chain and is built again in about a minute.
"""
import json
import shutil
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

UNITS = ("nu9-discovery-pir-publisher", "nu9-discovery-pir-query")
CALL = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "getblockcount", "params": []}).encode()
# The publisher gets past a reorg this shallow without help.
REORG = 20


def tip(node):
    """The node's newest height, or nothing while it can't answer."""
    try:
        call = urllib.request.Request(node, CALL, {"Content-Type": "application/json"})
        with urllib.request.urlopen(call, timeout=10) as reply:
            return json.load(reply)["result"]
    except (OSError, ValueError):
        return None


def published(data):
    """The newest block that the tables cover, or nothing before the first ones."""
    state = data / "state.json"
    active = json.loads(state.read_text())["discovery"]["active"] if state.exists() else None
    return active and active["map"]["anchor_height"]


def check(node, data):
    """Starts over if the tables end at a block that the chain no longer reaches."""
    # It stays until both services run again, so an interrupted pass is finished by the next one.
    old = data.with_name("data.old")
    if not old.exists():
        height, covered = tip(node), published(data)
        if height is None or covered is None or covered <= height + REORG:
            return
        print(f"chain is at {height}, but the tables end at {covered}. Starting over.", flush=True)
        subprocess.run(["systemctl", "stop", *UNITS], check=True)
        data.rename(old)
    subprocess.run(["systemctl", "start", *UNITS], check=True)
    shutil.rmtree(old)


if __name__ == "__main__":
    while True:
        check(sys.argv[1], Path(sys.argv[2]))
        time.sleep(5)
