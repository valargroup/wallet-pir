"""Clears what the lookup services remember of the old chain after a devnet reset.

A reset leaves the new chain shorter than the old one. The services handle a reorg, where
the new chain ends up longer, but two of their checks wait for that to happen:

- History and Details lookups ask whether their old newest block is still valid. The node
  has no block at that height to answer with, so they wait for the new chain to reach it.
- Status keeps its newest 4,096 blocks. After a deeper reset it has none left to compare.
"""
import json
import shutil
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

STATUS_WINDOW = 4096
# A reorg this shallow is overtaken within minutes without help.
REORG = 20
CALL = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "getblockcount", "params": []}).encode()
PROVIDERS = ("http://127.0.0.1:19462/provider/v1/current", "http://127.0.0.1:19463/provider/txid/v1/current")
LOOKUPS = ("history", "details")


def ask(url, body=None):
    """The JSON at `url`, or nothing while it can't answer."""
    try:
        call = urllib.request.Request(url, body, {"Content-Type": "application/json"})
        with urllib.request.urlopen(call, timeout=10) as reply:
            return json.load(reply)
    except (OSError, ValueError):
        return None


def tip(node):
    """The node's newest height, or nothing while it can't answer."""
    return (ask(node, CALL) or {}).get("result")


def on_new_chain(node):
    """Whether both transparent publishers offer a block that the node still has."""
    height = tip(node)
    offers = [ask(url) for url in PROVIDERS]
    return height is not None and all(
        offer and offer["eligibility"] == "canonical" and offer["anchor_height"] <= height for offer in offers
    )


def systemctl(action, *units):
    """Runs one systemctl action and fails loudly if it can't."""
    subprocess.run(["systemctl", action, *units], check=True)


def clear_status(data):
    """Makes Status read its newest blocks again."""
    systemctl("stop", "pir-devnet-publisher")
    shutil.rmtree(data / "publisher/status/source", ignore_errors=True)
    systemctl("start", "pir-devnet-publisher")


def clear_lookups(data, node):
    """Makes History and Details start from the publishers' new chain, reusing the bulk data they hold."""
    units = [f"pir-devnet-{name}" for name in LOOKUPS]
    systemctl("stop", *units)
    for name in LOOKUPS:
        for entry in (data / "query" / name).iterdir():
            if entry.name == "objects":
                continue
            shutil.rmtree(entry) if entry.is_dir() else entry.unlink()
    while not on_new_chain(node):
        time.sleep(2)
    systemctl("start", *units)


if __name__ == "__main__":
    node, data = sys.argv[1], Path(sys.argv[2])
    highest = 0
    while True:
        height = tip(node)
        if height is not None:
            if height < highest - REORG:
                print(f"chain went from {highest} back to {height}", flush=True)
                if height <= highest - STATUS_WINDOW:
                    clear_status(data)
                clear_lookups(data, node)
                print("lookups follow the new chain", flush=True)
                highest = height
            highest = max(highest, height)
        time.sleep(5)
