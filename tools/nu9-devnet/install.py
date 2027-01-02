"""Install one build for every PIR service on this server, or put the old one back.

update.py copies this file, pir_status.py and the programs to one folder and runs it there.
"""
import hashlib
import json
import shutil
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

import pir_status

STAGED = Path(__file__).resolve().parent
MANIFEST = Path("/opt/nu9-pir-status/pir-build.json")
INSTALLED = pir_status.PROGRAMS
SETTINGS = [*Path("/opt/pir-devnet").glob("*.json"), *Path("/var/lib/recovery-devnet/runs").glob("*/pir-*.json")]
# Restarted in this order, each with the products that have to catch up before the next one.
SERVICES = {
    "pir-devnet-publisher": ("receiver", "status", "enhance"),
    "pir-devnet-query": ("receiver", "status", "enhance"),
    "pir-devnet-transparent": ("transparent",),
    "pir-devnet-history": ("transparent",),
    "pir-devnet-details": ("transparent",),
    "recovery-devnet": ("recovery",),
}
PATIENCE = 20 * 60


def check():
    """Stops before anything changes if the new build refuses a service's settings."""
    for settings in SETTINGS:
        program = "pir-query-server" if "query" in settings.name else "pir-publisher"
        subprocess.run([STAGED / program, "--check", "--config", settings], check=True)


def tip():
    """The chain's newest height."""
    body = json.dumps({"id": 1, "method": "getblockcount", "params": []}).encode()
    call = urllib.request.Request("http://127.0.0.1:19450/", body, {"Content-Type": "application/json"})
    with urllib.request.urlopen(call, timeout=10) as reply:
        return json.load(reply)["result"]


def heights():
    """The height wallets get from each product, or 0 while it can't answer."""
    found = {name: service["height"] or 0 for name, service in pir_status.services({}).items()}
    try:
        recovery = json.loads(subprocess.check_output(["/usr/local/bin/recovery-devnet", "status"], timeout=10))
    except (ValueError, subprocess.SubprocessError):
        recovery = {"ready": False}
    for name, tree in {"recovery": recovery, **recovery.get("pools", {})}.items():
        found[name] = tree["served"]["height"] if tree["ready"] else 0
    return found


def expected(service, before):
    """The products that have to catch up after `service` restarts.

    Recovery's older pools count once they served `before` the update, since their first
    read of the chain takes longer than an update should wait.
    """
    older = [pool for pool in ("sapling", "orchard") if before.get(pool)]
    return [*SERVICES[service], *(older if service == "recovery-devnet" else [])]


def restart(service):
    """Restarts one service and fails loudly if it can't."""
    subprocess.run(["systemctl", "restart", service], check=True)


def caught_up(products, target):
    """Waits for every product to serve `target`, and says whether they all did."""
    deadline = time.monotonic() + PATIENCE
    while time.monotonic() < deadline:
        found = heights()
        if all(found[product] >= target for product in products):
            print(" ", found, flush=True)
            return True
        time.sleep(5)
    print("  stuck:", found, "wanted", target, flush=True)
    return False


def put(source, program):
    """Replaces a program in one step, so a service never starts half a file."""
    fresh = program.with_name(program.name + ".new")
    shutil.copyfile(source, fresh)
    fresh.chmod(0o755)
    fresh.replace(program)


def previous(program):
    """Where the program that `program` replaced is kept."""
    return program.with_name(program.name + ".previous")


def install(commit):
    """Updates every service, or restores them all once one doesn't catch up."""
    check()
    for program in INSTALLED:
        shutil.copy2(program, previous(program))
    restarted = []
    before = heights()
    try:
        for program in INSTALLED:
            put(STAGED / program.name, program)
        for service in SERVICES:
            print("Restarting", service, flush=True)
            restarted.append(service)
            # A block newer than the restart, since the old answer can outlive a broken publisher.
            target = tip() + 1
            restart(service)
            if not caught_up(expected(service, before), target):
                raise RuntimeError(f"{service} didn't catch up")
    except Exception:
        print("Putting the previous programs back", flush=True)
        for program in INSTALLED:
            put(previous(program), program)
        for service in restarted:
            restart(service)
        raise
    digests = {program.name: hashlib.sha256(program.read_bytes()).hexdigest() for program in INSTALLED}
    MANIFEST.write_text(json.dumps({"commit": commit, **digests}) + "\n")
    print("Every service runs", commit)


if __name__ == "__main__":
    install(sys.argv[1])
