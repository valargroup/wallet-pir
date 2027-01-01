"""Updates every PIR service on the devnet from one build, then restarts them together.

    sudo python3 install.py <folder with the built programs> <commit they were built from>

Recovery Witness and the other lookups keep their own copies of the programs, so updating one
by hand leaves the other behind. Nothing is replaced unless the build accepts every service's
settings. The replaced programs stay beside the new ones, with `.previous` added.
"""
import filecmp
import hashlib
import json
import shutil
import subprocess
import sys
from pathlib import Path

LOOKUPS, RECOVERY = Path("/opt/pir-devnet"), Path("/opt/recovery-devnet")
RECOVERY_RUNS = Path("/var/lib/recovery-devnet/runs")
VERSION = Path("/opt/nu9-pir-status/pir-build.json")
PROGRAMS = (
    LOOKUPS / "pir-publisher",
    LOOKUPS / "pir-query-server",
    RECOVERY / "pir-publisher",
    RECOVERY / "pir-query-server",
    RECOVERY / "recovery-witness-probe",
)


def check(built):
    """Stops if a program is missing, or was built without something a service needs."""
    subprocess.run([built / "recovery-witness-probe", "--help"], check=True, stdout=subprocess.DEVNULL)
    for name, pattern in (("pir-publisher", "publisher*.json"), ("pir-query-server", "query*.json")):
        settings = [*LOOKUPS.glob(pattern), *RECOVERY_RUNS.glob(f"*/{name}.json")]
        for path in settings:
            subprocess.run([built / name, "--config", path, "--check"], check=True, stdout=subprocess.DEVNULL)


def replace(program, built):
    """Swaps in the new program in one step. Installing one build twice keeps the older copy."""
    new = program.with_name(program.name + ".new")
    shutil.copyfile(built / program.name, new)
    new.chmod(0o755)
    if program.exists() and not filecmp.cmp(program, new, shallow=False):
        shutil.copy2(program, program.with_name(program.name + ".previous"))
    new.replace(program)


if __name__ == "__main__":
    built, commit = Path(sys.argv[1]), sys.argv[2]
    check(built)
    for program in PROGRAMS:
        replace(program, built)
    files = {str(path): hashlib.sha256(path.read_bytes()).hexdigest() for path in PROGRAMS}
    VERSION.write_text(json.dumps({"commit": commit, "files": files}))
    subprocess.run(["systemctl", "restart", "pir-devnet.target"], check=True)
