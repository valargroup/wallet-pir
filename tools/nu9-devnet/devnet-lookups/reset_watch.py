"""Helps the lookup services back after a devnet reset or a restart.

A reset leaves the new chain shorter than the old one. The services handle a reorg, where
the new chain ends up longer, but two of their checks wait for that to happen:

- History and Details lookups ask whether their old newest block is still valid. The node
  has no block at that height to answer with, so they wait for the new chain to reach it.
- Status keeps its newest 4,096 blocks. After a deeper reset it has none left to compare.

The highest block seen is saved, and lowered only once a cleanup is finished. So a reset
during a restart is still noticed, and an interrupted cleanup runs again.

After a restart, Status answers only once it has rebuilt everything between two blocks. At
its usual processor share Transparent's work can keep it from ever finishing in time, so
its publisher gets a larger share until Status is ready.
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
PUBLISHER_HEALTH = "http://127.0.0.1:19451/health"
# The publisher's CPUWeight from its unit, and the one it gets while Status rebuilds.
USUAL, REBUILDING = "400", "5000"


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


def share_processor():
    """Gives the publisher the larger share until Status is ready, then its usual one."""
    health = ask(PUBLISHER_HEALTH)
    wanted = USUAL if health and health["products"]["status"]["ready"] else REBUILDING
    show = ["systemctl", "show", "--property=CPUWeight", "--value", "pir-devnet-publisher"]
    if subprocess.check_output(show, text=True).strip() != wanted:
        systemctl("set-property", "--runtime", "pir-devnet-publisher", f"CPUWeight={wanted}")
        print(f"publisher's processor share is now {wanted}", flush=True)


def clear_status(data):
    """Makes Status read its newest blocks again."""
    systemctl("stop", "pir-devnet-publisher")
    shutil.rmtree(data / "publisher/status/source", ignore_errors=True)
    systemctl("start", "pir-devnet-publisher")


def clear_lookups(data, node):
    """Makes History and Details start from the publishers' new chain."""
    units = [f"pir-devnet-{name}" for name in LOOKUPS]
    systemctl("stop", *units)
    for name in LOOKUPS:
        shutil.rmtree(data / "query" / name, ignore_errors=True)
    while not on_new_chain(node):
        share_processor()
        time.sleep(2)
    systemctl("start", *units)


if __name__ == "__main__":
    node, data = sys.argv[1], Path(sys.argv[2])
    saved = data / "highest-block"
    highest = int(saved.read_text()) if saved.exists() else 0
    while True:
        height = tip(node)
        if height is not None and (height > highest or height < highest - REORG):
            if height < highest:
                print(f"chain went from {highest} back to {height}", flush=True)
                if height <= highest - STATUS_WINDOW:
                    clear_status(data)
                clear_lookups(data, node)
                print("lookups follow the new chain", flush=True)
            highest = height
            new = saved.with_suffix(".new")
            new.write_text(str(height))
            new.replace(saved)
        share_processor()
        time.sleep(5)
