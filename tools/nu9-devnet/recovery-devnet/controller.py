"""Run two Recovery Witness processes and admit wallets only on a verified chain.

One publisher and one query server hold a recovery tree for each note pool. Every pool is
checked and opened on its own, so a first read of Sapling or Orchard never closes Ironwood.
"""
import asyncio
import hashlib
import json
import shutil
import ssl
import struct
import tempfile
import time
import uuid
from pathlib import Path

from aiohttp import ClientError, ClientSession, ClientTimeout, web

BIN = Path("/opt/recovery-devnet")
CONFIG = Path("/etc/recovery-devnet")
STATE = Path("/var/lib/recovery-devnet")
QUERY = "http://127.0.0.1:19444"
RPC = "http://127.0.0.1:19440/"
PATH = "/recovery-witness/v1/"
GRACE = 30
POLL = 5
# The first block that can add a note to each older pool, as the programs' presets have it.
# A custom network serves Ironwood alone.
OLD_POOLS = {
    "Mainnet": dict(sapling=419_200, orchard=1_687_104),
    "Testnet": dict(sapling=280_000, orchard=1_842_420),
}
PUBLISHER_PORTS = dict(ironwood=19442, sapling=19438, orchard=19439)


def save(path, data):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data) + "\n")
    tmp.replace(path)


class Tree:
    """One pool's recovery tree: where it is kept and whether wallets may use it."""

    def __init__(self, pool, first_height):
        self.pool = pool
        self.first_height = first_height
        self.port = PUBLISHER_PORTS[pool]
        # Ironwood came first and keeps the names it had when it was the only pool.
        suffix = "" if pool == "ironwood" else "-" + pool
        self.section = "recovery_witness" + suffix.replace("-", "_")
        self.publisher = "publisher" + suffix
        self.query = "query" + suffix
        self.checkpoints = "checkpoints" + suffix
        self.requests = set()
        self.saved = set()
        self.restart("starting")

    def restart(self, reason):
        """Forget what was checked, as for a new chain or new processes."""
        self.close(reason)
        self.saved.clear()
        self.served = None
        self.tested = False

    def close(self, reason):
        """Stop admitting wallets and drop the requests in progress."""
        self.reason = reason
        self.ready = False
        for request in tuple(self.requests):
            request.cancel()


def trees(profile):
    """Every pool this network serves, with Ironwood first."""
    first = dict(ironwood=profile["activation_height"], **OLD_POOLS.get(profile["name"], {}))
    return {pool: Tree(pool, height) for pool, height in first.items()}


def configs(profile, root):
    genesis = list(bytes.fromhex(profile["genesis"])[::-1])
    name = profile["name"]
    if len(genesis) != 32 or not any(genesis) or profile["activation_height"] < 1:
        raise ValueError("invalid chain profile")
    publisher = dict(
        management_listen="127.0.0.1:19441",
        chain=dict(rpc_url=RPC, no_auth=True, poll_ms=2000))
    query = dict(management_listen="127.0.0.1:19447", public_listen="127.0.0.1:19444")
    for tree in trees(profile).values():
        identity = dict(genesis=genesis, activation_height=tree.first_height)
        network = name.lower() if name in ("Mainnet", "Testnet") else {
            "custom": dict(name=name, **identity)
        }
        publisher[tree.section] = dict(enabled=True, settings=dict(
            data_dir=str(root / tree.publisher), network=network,
            bind=f"127.0.0.1:{tree.port}"))
        query[tree.section] = dict(enabled=True, settings=dict(
            publisher="https://127.0.0.1:19443", publisher_ca=str(CONFIG / "ca.crt"),
            state_dir=str(root / tree.query), network=name, poll_seconds=2, **identity))
    return {"pir-publisher": publisher, "pir-query-server": query}


# The publisher commits leaves before each fixed-width block record (store.rs).
# Only these two append-only prefixes are portable across generations. Publishing
# state, query tables and wallet admission must start fresh.
RECORD = struct.Struct("<I32sQ")
SAVES = ("after-nu9", "before-nu9", "caught-up")


def copy_prefix(source, target, length):
    digest = hashlib.sha256()
    with source.open("rb") as reader, target.open("xb") as writer:
        while length:
            data = reader.read(min(length, 1024 * 1024))
            if not data:
                raise ValueError("short recovery journal")
            writer.write(data)
            digest.update(data)
            length -= len(data)
    return digest.hexdigest()


def copy_index(source, target, anchor, *, restore):
    """Copy a complete checkpoint or leave the destination absent."""
    height = anchor["height"]
    blocks = (height - anchor["activation"] + 1) * RECORD.size
    notes = anchor["notes"]
    target.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=target.parent) as tmp:
        staged = Path(tmp) / "index"
        staged.mkdir()
        manifest = dict(anchor, format=1)
        for name, size in (("blocks.bin", blocks), ("leaves.bin", notes * 32)):
            manifest[name] = copy_prefix(source / name, staged / name, size)
        with (staged / "blocks.bin").open("rb") as records:
            records.seek(-RECORD.size, 2)
            actual, block_hash, count = RECORD.unpack(records.read(RECORD.size))
        if (actual, block_hash[::-1].hex(), count) != (height, anchor["hash"], notes):
            raise ValueError("journal disagrees with the validator checkpoint")
        if restore:
            if json.loads((source / "index.json").read_text()) != manifest:
                raise ValueError("recovery checkpoint checksum or profile mismatch")
        else:
            save(staged / "index.json", manifest)
            if target.exists():
                target.rename(Path(tmp) / "previous")
        staged.rename(target)


class Paused(Exception):
    """A check has to succeed before the wallet endpoint can open."""


# What a failed or malformed answer raises. The pool it concerns closes until a check passes.
UNAVAILABLE = (OSError, TimeoutError, ClientError, KeyError, ValueError, TypeError)


def notes_in(block, pool):
    """How many notes `pool` holds after `block`. The validator leaves out an empty old pool."""
    if pool == "ironwood":
        return block["trees"][pool]["size"]
    return block["trees"].get(pool, {}).get("size", 0)


class Controller:
    def __init__(self, profile, http, state=STATE):
        self.profile = profile
        self.http = http
        self.state = state
        self.key = hashlib.sha256(json.dumps(profile, sort_keys=True).encode()).hexdigest()
        self.children = []
        self.trees = trees(profile)
        self.deadline = 0
        self.generation = None
        self.source_height = None
        self.verified = None
        self.attempt = None
        self.calls = 0
        self.tips = {}
        self.options = {"headers": {"Content-Type": "application/json"}}
        if profile.get("relay"):
            self.options = dict(
                headers={"Authorization": "Bearer " + (CONFIG / "access").read_text().strip()},
                ssl=ssl.create_default_context(cafile=str(CONFIG / "rpc.crt")))
        self.force = state / "rebuild"

    def close(self, reason):
        """Stop admitting wallets to every pool."""
        for tree in self.trees.values():
            tree.close(reason)

    def admitted(self, pool="ironwood"):
        return (self.trees[pool].ready and time.monotonic() < self.deadline
                and not self.force.exists() and not (self.state / "pause").exists())

    async def wallet(self, request):
        pool = request.match_info.get("pool", "ironwood")
        if pool not in self.trees:
            raise web.HTTPNotFound()
        if not self.admitted(pool):
            raise web.HTTPServiceUnavailable()
        requests = self.trees[pool].requests
        task = asyncio.current_task()
        requests.add(task)
        try:
            body = await request.read()
            async with self.http.request(request.method, QUERY + request.path, data=body,
                                         allow_redirects=False, timeout=60) as answer:
                payload = await answer.read()
                if not self.admitted(pool):
                    raise web.HTTPServiceUnavailable()
                return web.Response(status=answer.status, body=payload,
                                    headers={"Cache-Control": "no-store"})
        finally:
            requests.discard(task)

    async def node(self, data, generation):
        self.calls += 1
        async with self.http.post(self.profile["rpc_url"], data=data, allow_redirects=False,
                                  timeout=12, **self.options) as reply:
            if reply.status != 200:
                raise Paused("RPC unavailable")
            if self.profile.get("relay") and reply.headers.get("X-Generation") != generation:
                self.close("RPC generation changed")
                raise Paused("RPC generation changed")
            return await reply.read()

    async def relay(self, request):
        generation = self.generation
        if generation is None:
            raise web.HTTPServiceUnavailable()
        try:
            data = await self.node(await request.read(), generation)
            if self.generation != generation:
                raise Paused()
            return web.Response(body=data, content_type="application/json")
        except (ClientError, TimeoutError, Paused):
            raise web.HTTPServiceUnavailable() from None

    async def call(self, generation, method, *params):
        data = json.dumps(dict(id="check", method=method, params=params)).encode()
        return json.loads(await self.node(data, generation))["result"]

    async def check_source(self):
        url = self.profile.get("generation_url")
        status = None
        if url:
            try:
                async with self.http.get(url, timeout=3, allow_redirects=False) as response:
                    if response.status == 200:
                        status = (await response.json())["network"]
            except (ClientError, TimeoutError, KeyError, ValueError, TypeError):
                pass
            if not isinstance(status, dict):
                status = None
            if status and status.get("generation") != self.generation:
                self.close("generation changed")
                self.verified = None
            if status and status["synced"] is not True:
                raise Paused("node is syncing")
            if status and not 0 <= time.time() - status["updated"] < GRACE:
                status = None
            if status is None:
                if not self.verified or time.monotonic() >= self.deadline:
                    raise Paused("waiting for fresh generation")
                status = self.verified
            generation = status["generation"]
            deadline = time.monotonic() + GRACE - max(0, time.time() - status["updated"])
            if not isinstance(generation, str) or not generation:
                raise Paused("missing generation")
            if status["schedule"]["NU6.3"] != self.profile["activation_height"]:
                raise Paused("wrong activation")
            if await self.call(generation, "getblockhash", status["height"]) != status["tip"]:
                raise Paused("status and validator disagree")
        else:
            generation = "manual"
            deadline = time.monotonic() + GRACE
        if await self.call(generation, "getblockhash", 0) != self.profile["genesis"]:
            raise Paused("wrong genesis")
        tip = await self.call(generation, "getblockcount")
        if tip < self.profile["activation_height"]:
            raise Paused("waiting for activation")
        if time.monotonic() >= deadline:
            raise Paused("generation check expired")
        self.source_height = tip
        self.deadline = deadline
        self.verified = status
        return generation

    async def stop(self):
        self.close("stopping")
        self.generation = None
        for child in self.children:
            if child.returncode is None:
                child.terminate()
        for child in self.children:
            try:
                await asyncio.wait_for(child.wait(), 10)
            except TimeoutError:
                child.kill()
                await child.wait()
        self.children.clear()

    async def checkpoint_tips(self, generation):
        # This relay is specific to the shared NU9 Testnet fork.
        if not self.profile.get("relay") or self.profile["name"] != "Testnet":
            return {}
        url = self.profile["rpc_url"].rstrip("/") + "/checkpoints"
        try:
            async with self.http.get(url, allow_redirects=False, timeout=4, **self.options) as response:
                if response.status != 200 or response.headers.get("X-Generation") != generation:
                    return {}
                tips = await response.json()
                return {name: tips[name] for name in SAVES if name in tips}
        except (ClientError, TimeoutError, ValueError, TypeError):
            return {}

    async def checkpoint_anchor(self, tree, generation, name):
        tip = self.tips[name]
        height = tip["height"]
        activation = tree.first_height
        if not activation <= height <= self.source_height:
            return None
        digest = await self.call(generation, "getblockhash", height)
        if digest != tip["hash"]:
            return None
        block = await self.call(generation, "getblock", digest, 1)
        return dict(name=name, profile=self.key, activation=activation, height=height,
                    hash=digest, notes=notes_in(block, tree.pool))

    async def restore_index(self, tree, generation, root):
        for name in self.tips:
            source = self.state / tree.checkpoints / name
            if not source.is_dir():
                continue
            try:
                anchor = await self.checkpoint_anchor(tree, generation, name)
                if anchor:
                    await asyncio.to_thread(copy_index, source,
                                            root / tree.publisher / "Testnet", anchor, restore=True)
                    return name
            except (OSError, ValueError, KeyError, TypeError) as error:
                print("Ignoring unusable PIR index", tree.pool, name, type(error).__name__, flush=True)
        return None

    async def save_indexes(self, tree):
        for name, tip in self.tips.items():
            if name in tree.saved or tip["height"] > tree.served["height"]:
                continue
            try:
                anchor = await self.checkpoint_anchor(tree, self.generation, name)
                if anchor:
                    source = (self.state / "runs" / self.attempt["run"]
                              / tree.publisher / "Testnet")
                    target = self.state / tree.checkpoints / name
                    await asyncio.to_thread(copy_index, source, target, anchor, restore=False)
                tree.saved.add(name)
            except (OSError, ValueError, KeyError, TypeError) as error:
                print("Could not save PIR index", tree.pool, name, type(error).__name__, flush=True)

    async def start(self, generation):
        await self.stop()
        marker = self.state / "attempt.json"
        old = json.loads(marker.read_text()) if marker.exists() else {}
        self.tips = await self.checkpoint_tips(generation)
        forced = self.force.exists()
        fresh = forced or old.get("generation") != generation or old.get("profile") != self.key
        if fresh:
            # Never use an external generation string as a directory name.
            old = dict(profile=self.key, generation=generation, run=uuid.uuid4().hex,
                       started=time.time(), target=self.source_height)
        root = self.state / "runs" / uuid.UUID(hex=old["run"]).hex
        root.mkdir(parents=True, exist_ok=True)
        if fresh:
            if not forced:
                old["restored"] = {pool: await self.restore_index(tree, generation, root)
                                   for pool, tree in self.trees.items()}
            save(marker, old)
            if forced:
                self.force.unlink(missing_ok=True)
        self.attempt = old
        self.generation = generation
        for tree in self.trees.values():
            tree.restart("replaying")
        for binary, config in configs(self.profile, root).items():
            if binary == "pir-query-server":
                await self.wait_for_discovery()
            path = root / (binary + ".json")
            save(path, config)
            self.children.append(await asyncio.create_subprocess_exec(
                BIN / binary, "--config", path))

    async def wait_for_discovery(self):
        # The query host checks discovery once at startup. Wait for the publisher.
        async with asyncio.timeout(15):
            while True:
                try:
                    async with self.http.get(
                            "http://127.0.0.1:19441/.well-known/pir-service-discovery",
                            timeout=1) as response:
                        if response.status == 200:
                            return
                except (ClientError, TimeoutError):
                    pass
                await asyncio.sleep(0.2)

    async def probe(self, tree, encrypted=False):
        args = ["--rpc-url", RPC, "--activation-height", str(tree.first_height)] \
            if encrypted else ["--head-only"]
        proc = await asyncio.create_subprocess_exec(
            BIN / "recovery-witness-probe", "--origin", QUERY, "--network", self.profile["name"],
            "--pool", tree.pool, *args, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
        try:
            data, _ = await asyncio.wait_for(proc.communicate(), 25)
        finally:
            if proc.returncode is None:
                proc.kill()
                await proc.wait()
        if proc.returncode:
            raise Paused("waiting for encrypted lookup" if encrypted else "waiting for head")
        return json.loads(data)

    async def verify(self, tree):
        """Open a pool once what wallets get from it matches the validator's chain."""
        head = await self.probe(tree)
        tree.served = head
        height = head["height"]
        if height < min(self.source_height, self.attempt["target"]):
            raise Paused("replaying")
        if await self.call(self.generation, "getblockhash", height) != head["hash"]:
            raise Paused("head is off chain")
        block = await self.call(self.generation, "getblock", head["hash"], 1)
        if notes_in(block, tree.pool) != head["notes"]:
            raise Paused("wrong note count")
        if head["notes"] >= 256 and not tree.tested:
            tree.close("checking first encrypted lookup")
            report = await self.probe(tree, True)
            if not report["passed"] or report["hash"] != await self.call(
                    self.generation, "getblockhash", report["height"]):
                raise Paused("query check failed")
            tree.tested = True
        if not tree.ready:
            if await self.check_source() != self.generation or self.force.exists():
                raise Paused("recheck generation")
            if tree.pool == "ironwood" and "opened" not in self.attempt:
                self.attempt["opened"] = time.time()
                save(self.state / "attempt.json", self.attempt)
            tree.ready = True
            if all(other.ready for other in self.trees.values()):
                await self.remove_old_runs()
        tree.reason = "serving" if tree.tested else "head only"

    async def remove_old_runs(self):
        """Delete what earlier runs left, once every pool has a verified replacement."""
        for directory in (self.state / "runs").iterdir():
            if (directory.name != self.attempt["run"] and directory.is_dir()
                    and not directory.is_symlink() and len(directory.name) == 32
                    and all(c in "0123456789abcdef" for c in directory.name)):
                await asyncio.to_thread(shutil.rmtree, directory)

    async def tick(self):
        if self.force.exists() or (self.state / "pause").exists():
            self.close("operator request")
        if (self.state / "pause").exists():
            return
        generation = await self.check_source()
        if self.force.exists() or self.generation != generation or len(self.children) != 2:
            await self.start(generation)
        if any(child.returncode is not None for child in self.children):
            raise RuntimeError("recovery process stopped")
        for tree in self.trees.values():
            try:
                await self.verify(tree)
            except Paused as error:
                tree.close(str(error))
            except UNAVAILABLE as error:
                tree.close(type(error).__name__)
            if tree.tested and self.admitted(tree.pool) and len(tree.saved) < len(self.tips):
                await self.save_indexes(tree)

    async def watch(self):
        while True:
            try:
                await self.tick()
            except Paused as error:
                self.close(str(error))
            except UNAVAILABLE as error:
                self.close(type(error).__name__)
            # The top level describes Ironwood, as it did when that was the only pool.
            pools = {pool: dict(state=tree.reason, ready=self.admitted(pool), served=tree.served)
                     for pool, tree in self.trees.items()}
            save(self.state / "status.json", dict(
                **pools.pop("ironwood"), pools=pools, generation=self.generation,
                updated=time.time(), last_verified=self.verified and self.verified["updated"],
                source_height=self.source_height,
                attempt=self.attempt, rpc_calls=self.calls))
            await asyncio.sleep(POLL)


async def run():
    async with ClientSession(timeout=ClientTimeout(total=15), trust_env=False) as http:
        control = Controller(json.loads((CONFIG / "network.json").read_text()), http)
        wallet = web.Application(client_max_size=16 << 20)
        for path in (PATH, PATH + "{pool:sapling|orchard}/"):
            wallet.router.add_get(path + "head", control.wallet, allow_head=False)
            wallet.router.add_get(path + "public/{table}", control.wallet, allow_head=False)
            wallet.router.add_post(path + "query", control.wallet)
        rpc = web.Application(client_max_size=2048)
        rpc.router.add_post("/", control.relay)
        for app, port in ((rpc, 19440), (wallet, 19445)):
            runner = web.AppRunner(app, access_log=None)
            await runner.setup()
            await web.TCPSite(runner, "127.0.0.1", port).start()
        try:
            await control.watch()
        finally:
            await control.stop()


if __name__ == "__main__":
    asyncio.run(run())
