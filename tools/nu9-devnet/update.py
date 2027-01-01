"""Update every PIR service on the NU9 devnet to one wallet-pir commit.

python3 tools/nu9-devnet/update.py --builder <ssh host> [commit]

Builds on the builder, then hands the programs to install.py on the server. The commit has
to be on wallet-pir's main branch, and is its newest one by default.
"""
import argparse
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
PROGRAMS = ("pir-publisher", "pir-query-server", "recovery-witness-probe")

# One build holds every product. Each service's settings pick what it runs.
# Without native-reinspiring, Enhance and Status speak older protocols that wallets refuse.
BUILD = """set -euo pipefail
[ -f ~/.cargo/env ] && . ~/.cargo/env
mkdir -p ~/nu9-pir-build && cd ~/nu9-pir-build
[ -d wallet-pir ] || git clone -q https://github.com/valargroup/wallet-pir.git
cd wallet-pir
git fetch -q origin main
commit=$(git rev-parse --verify "${1:-origin/main}^{commit}")
git merge-base --is-ancestor "$commit" origin/main || { echo "$commit is not on main" >&2; exit 1; }
git checkout -q --detach "$commit"
features=pir-e2e-tests/recovery-witness-probe,pir-publisher/rocksdb-reader
for product in receiver status enhance transparent-history transparent-detail recovery-witness native-reinspiring; do
  features+=,pir-publisher/$product,pir-query-server/$product
done
export RUSTFLAGS="-C target-cpu=x86-64-v3 -C target-feature=+pclmulqdq"
export BINDGEN_EXTRA_CLANG_ARGS="-I$(gcc -print-file-name=include)"
cargo build --locked --profile release-fast --features "$features" \\
  -p pir-publisher -p pir-query-server -p pir-e2e-tests \\
  --bin pir-publisher --bin pir-query-server --bin recovery-witness-probe >&2
echo "$commit"
"""


def ssh(host, *command, **options):
    """Runs a command on `host` and returns what it printed."""
    call = ["ssh", "-o", "ServerAliveInterval=30", host, *command]
    return subprocess.run(call, check=True, text=True, stdout=subprocess.PIPE, **options).stdout


def main():
    """Builds the commit and, unless told to stop there, installs it."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("commit", nargs="?", default="origin/main")
    parser.add_argument("--builder", required=True, help="Ubuntu 24.04 x86-64 host with rustup, g++ and libclang")
    parser.add_argument("--server", default="root@recovery-pir-devnet")
    parser.add_argument("--build-only", action="store_true", help="stop before anything reaches the server")
    args = parser.parse_args()
    commit = ssh(args.builder, "bash", "-s", "--", args.commit, input=BUILD).strip()
    print("Built", commit, flush=True)
    if args.build_only:
        return
    with tempfile.TemporaryDirectory() as folder:
        built = f"{args.builder}:nu9-pir-build/wallet-pir/target/release-fast/"
        subprocess.run(["scp", "-q", *(built + name for name in PROGRAMS), folder], check=True)
        # Its own folder, so another update can't change files that a running install still reads.
        staged = ssh(args.server, "mktemp", "-d", "/opt/pir-update.XXXXXX").strip()
        files = [HERE / "install.py", HERE / "devnet-lookups/pir_status.py", *(Path(folder) / name for name in PROGRAMS)]
        subprocess.run(["scp", "-q", *map(str, files), f"{args.server}:{staged}/"], check=True)
    # As its own unit, the install finishes even if this connection drops, and only one can run.
    print("Installing. Follow it on the server with: journalctl -fu pir-update", flush=True)
    install = f"""start=$(date +%s)
systemd-run --quiet --unit=pir-update --collect --wait python3 -B {staged}/install.py {commit}
code=$?
journalctl -u pir-update --since @$start -o cat --no-pager
rm -rf {staged}
exit $code"""
    sys.exit(subprocess.run(["ssh", "-o", "ServerAliveInterval=30", args.server, install]).returncode)


if __name__ == "__main__":
    main()
