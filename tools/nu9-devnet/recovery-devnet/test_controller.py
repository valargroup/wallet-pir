"""Exercise reset behavior with a real HTTP status feed and private block RPC."""
import asyncio
import json
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

from aiohttp import ClientSession, web
from aiohttp.test_utils import TestServer

from controller import OLD_POOLS, Controller, Paused, configs
from source import allowed

POOLS = ("ironwood", "sapling", "orchard")


class ResetTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.feed = dict(generation="A", height=40, tip="hash40", synced=True,
                         updated=int(time.time()), schedule={"NU6.3": 20})
        self.notes = 256
        self.old_pools = {}
        self.genesis = "12" * 32
        self.offline = False

        async def status(request):
            if self.offline:
                raise web.HTTPServiceUnavailable()
            return web.json_response({"network": self.feed})

        async def rpc(request):
            call = await request.json()
            params = call["params"]
            if call["method"] == "getblockhash":
                value = self.genesis if params[0] == 0 else f"hash{params[0]}"
            elif call["method"] == "getblock":
                value = {"trees": {"ironwood": {"size": self.notes}, **self.old_pools}}
            else:
                value = 41
            return web.json_response({"result": value})

        app = web.Application()
        app.router.add_get("/status", status)
        app.router.add_post("/", rpc)
        server = TestServer(app)
        await server.start_server()
        self.addAsyncCleanup(server.close)
        self.http = ClientSession()
        self.addAsyncCleanup(self.http.close)
        self.profile = dict(name="Custom", genesis=self.genesis, activation_height=20,
                            rpc_url=str(server.make_url("/")),
                            generation_url=str(server.make_url("/status")))
        self.start_patch = patch("asyncio.create_subprocess_exec", new_callable=AsyncMock)
        self.launch = self.start_patch.start()
        self.addCleanup(self.start_patch.stop)
        self.launch.return_value.returncode = None
        self.launch.return_value.terminate = lambda: None
        self.c = self.controller()

    def controller(self):
        c = Controller(self.profile, self.http, self.root)
        c.wait_for_discovery = AsyncMock()

        async def probe(tree, encrypted=False):
            notes = self.notes if tree.pool == "ironwood" else self.old_pools[tree.pool]["size"]
            return dict(height=41, hash="hash41", notes=notes, passed=True)

        c.probe = AsyncMock(side_effect=probe)
        return c

    def testnet(self):
        """Switch to a profile that also serves the two older pools."""
        self.profile["name"] = "Testnet"
        self.old_pools = {"sapling": {"size": 300}, "orchard": {"size": 300}}
        early = patch.dict(OLD_POOLS, Testnet=dict(sapling=5, orchard=10))
        early.start()
        self.addCleanup(early.stop)
        self.c = self.controller()

    async def tick(self):
        try:
            await self.c.tick()
        except Paused as exc:
            self.c.close(str(exc))

    async def test_restart_and_forced_rebuild(self):
        await self.tick()
        self.assertTrue(self.c.admitted())
        old = self.c.attempt["run"]
        self.c = self.controller()
        self.assertFalse(self.c.admitted())
        await self.tick()
        self.assertEqual(old, self.c.attempt["run"])
        self.c.force.touch()
        self.assertFalse(self.c.admitted())
        await self.tick()
        self.assertNotEqual(old, self.c.attempt["run"])
        self.assertTrue(self.c.admitted())
        self.assertFalse((self.root / "runs" / old).exists())

    async def test_change_during_first_query_does_not_admit_superseded_table(self):
        await self.tick()
        old = self.c.attempt["run"]
        pending = asyncio.create_task(asyncio.Event().wait())
        self.c.trees["ironwood"].requests.add(pending)
        self.feed["generation"] = "B"
        original = self.c.probe

        async def reset_during_lookup(tree, encrypted=False):
            if encrypted:
                self.feed["generation"] = "C"
            return await original(tree, encrypted)

        self.c.probe = reset_during_lookup
        await self.tick()
        self.assertTrue(pending.cancelled())
        self.assertFalse(self.c.admitted())
        self.assertTrue((self.root / "runs" / old).exists())
        await self.tick()
        self.assertEqual(self.c.generation, "C")
        self.assertTrue(self.c.admitted())
        self.assertEqual(len(list((self.root / "runs").iterdir())), 1)

    async def test_outage_quiet_height_stale_status_and_wrong_node(self):
        await self.tick()
        old = self.c.attempt["run"]
        self.offline = True
        await self.tick()
        self.assertTrue(self.c.admitted())
        self.c.deadline = time.monotonic() - 1
        await self.tick()
        self.assertFalse(self.c.admitted())
        self.offline = False
        self.feed["updated"] -= 60
        await self.tick()
        self.assertFalse(self.c.admitted())
        self.feed["updated"] = int(time.time())
        await self.tick()
        self.assertTrue(self.c.admitted())
        self.feed["tip"] = "wrong"
        await self.tick()
        self.assertFalse(self.c.admitted())
        self.assertEqual(self.c.attempt["run"], old)

    async def test_manual_network_and_head_only_to_table(self):
        del self.profile["generation_url"]
        self.c = self.controller()
        self.notes = 255
        await self.tick()
        self.assertTrue(self.c.admitted())
        self.assertFalse(self.c.trees["ironwood"].tested)
        self.notes = 256
        await self.tick()
        self.assertTrue(self.c.trees["ironwood"].tested)
        self.c.probe.assert_any_await(self.c.trees["ironwood"], True)
        self.genesis = "34" * 32
        await self.tick()
        self.assertFalse(self.c.admitted())

    async def test_wrong_schedule_and_disallowed_methods(self):
        self.feed["schedule"]["NU6.3"] += 1
        await self.tick()
        self.launch.assert_not_awaited()
        self.assertFalse(allowed("sendrawtransaction", ["ff"]))
        self.assertFalse(allowed("getblock", ["1", 2]))
        self.assertTrue(allowed("getblock", ["1", 0]))
        self.assertTrue(allowed("getblockhash", [1]))
        self.assertTrue(allowed("getblockcount", []))
        pair = configs(self.profile, self.root)
        self.assertEqual(set(pair), {"pir-publisher", "pir-query-server"})
        self.assertNotIn("receiver", json.dumps(pair))

    async def test_an_older_pool_opens_and_closes_without_touching_ironwood(self):
        self.testnet()
        original = self.c.probe
        reading = {"sapling"}

        async def probe(tree, encrypted=False):
            if tree.pool in reading:
                raise Paused("waiting for head")
            return await original(tree, encrypted)

        self.c.probe = probe
        await self.tick()
        self.assertEqual([self.c.admitted(pool) for pool in POOLS], [True, False, True])
        self.assertEqual(self.c.trees["sapling"].reason, "waiting for head")
        reading.clear()
        await self.tick()
        self.assertTrue(self.c.admitted("sapling"))
        # A table that disagrees with the chain closes that pool alone.
        self.old_pools["orchard"] = {"size": 301}
        self.c.probe = AsyncMock(return_value=dict(height=41, hash="hash41", notes=300))
        self.notes = 300
        await self.tick()
        self.assertEqual([self.c.admitted(pool) for pool in POOLS], [True, True, False])
        self.assertEqual(self.c.trees["orchard"].reason, "wrong note count")

    async def test_every_pool_has_its_own_settings(self):
        self.testnet()
        pair = configs(self.profile, self.root)
        for binary, listener in (("pir-publisher", "data_dir"), ("pir-query-server", "state_dir")):
            sections = [pair[binary][name]["settings"] for name in (
                "recovery_witness", "recovery_witness_sapling", "recovery_witness_orchard")]
            self.assertEqual(len({section[listener] for section in sections}), 3)
        self.assertEqual([section["activation_height"] for section in sections], [20, 5, 10])

    async def test_reset_copies_only_the_verified_prefix_and_rechecks_wallet_access(self):
        from controller import RECORD

        self.testnet()
        digest = "ab" * 32
        self.c.checkpoint_tips = AsyncMock(return_value={
            "before-nu9": {"height": 20, "hash": digest},
        })
        original = self.c.call

        async def read(generation, method, *args):
            if method == "getblockhash" and args == (20,):
                return digest
            if method == "getblock" and args[0] == digest:
                return {"trees": dict.fromkeys(POOLS, {"size": 1})}
            return await original(generation, method, *args)

        self.c.call = read
        await self.c.check_source()
        await self.c.start("A")
        record = RECORD.pack(20, bytes.fromhex(digest), 1)
        folders = {"ironwood": "", "sapling": "-sapling", "orchard": "-orchard"}
        prefixes = {}
        for pool, suffix in folders.items():
            journal = self.root / "runs" / self.c.attempt["run"] / f"publisher{suffix}/Testnet"
            journal.mkdir(parents=True)
            leaf = pool[:1].encode() * 32
            # One record for every block since the pool's first, and one past the saved tip.
            early = b"".join(RECORD.pack(height, bytes(32), 0)
                             for height in range(self.c.trees[pool].first_height, 20))
            prefixes[pool] = early + record
            (journal / "blocks.bin").write_bytes(prefixes[pool] + RECORD.pack(21, bytes(32), 2))
            (journal / "leaves.bin").write_bytes(leaf + b"y" * 32)
        await self.tick()
        for pool, suffix in folders.items():
            index = self.root / f"checkpoints{suffix}/before-nu9"
            self.assertEqual((index / "blocks.bin").read_bytes(), prefixes[pool])
            self.assertEqual((index / "leaves.bin").read_bytes(), pool[:1].encode() * 32)
        self.feed["generation"] = "B"
        await self.c.start("B")
        self.assertFalse(self.c.admitted())
        self.assertEqual(self.c.attempt["restored"], dict.fromkeys(POOLS, "before-nu9"))
        for pool, suffix in folders.items():
            run = self.root / "runs" / self.c.attempt["run"]
            copied = run / f"publisher{suffix}/Testnet/leaves.bin"
            saved = self.root / f"checkpoints{suffix}/before-nu9/leaves.bin"
            self.assertFalse(copied.samefile(saved))
            self.assertEqual(copied.read_bytes(), pool[:1].encode() * 32)
        await self.tick()
        for pool in POOLS:
            self.assertTrue(self.c.admitted(pool))
        # Each pool had its head and one encrypted lookup checked on both chains.
        self.assertEqual(self.c.probe.await_count, 4 * len(POOLS))
        self.c.force.touch()
        await self.c.start("B")
        self.assertIsNone(self.c.attempt.get("restored"))
        self.assertFalse(self.c.admitted())

    async def test_damaged_or_incompatible_indexes_are_never_reused(self):
        from controller import RECORD, copy_index

        anchor = dict(name="before-nu9", height=20, activation=20,
                      hash="ab" * 32, notes=1, profile="original")
        source = self.root / "journal"
        source.mkdir()
        (source / "blocks.bin").write_bytes(RECORD.pack(20, bytes.fromhex(anchor["hash"]), 1))
        (source / "leaves.bin").write_bytes(bytes(32))
        index = self.root / "checkpoints/before-nu9"
        copy_index(source, index, anchor, restore=False)
        self.c.tips = {"before-nu9": anchor}
        target = self.root / "new"
        tree = self.c.trees["ironwood"]
        for change in (dict(profile="another"), dict(hash="cd" * 32), dict(notes=2)):
            self.c.checkpoint_anchor = AsyncMock(return_value={**anchor, **change})
            self.assertIsNone(await self.c.restore_index(tree, "B", target))
        (index / "leaves.bin").write_bytes(b"z" * 32)
        self.c.checkpoint_anchor = AsyncMock(return_value=anchor)
        self.assertIsNone(await self.c.restore_index(tree, "B", target))
        self.assertFalse((target / "publisher/Testnet").exists())
