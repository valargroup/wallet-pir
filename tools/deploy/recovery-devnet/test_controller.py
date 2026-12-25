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

from controller import Controller, Paused, configs
from source import allowed


class ResetTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.feed = dict(generation="A", height=40, tip="hash40", synced=True,
                         updated=int(time.time()), schedule={"NU6.3": 20})
        self.notes = 256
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
                value = {"trees": {"ironwood": {"size": self.notes}}}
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

        async def probe(encrypted=False):
            return dict(height=41, hash="hash41", notes=self.notes, passed=True)

        c.probe = AsyncMock(side_effect=probe)
        return c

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
        self.c.requests.add(pending)
        self.feed["generation"] = "B"
        original = self.c.probe

        async def reset_during_lookup(encrypted=False):
            if encrypted:
                self.feed["generation"] = "C"
            return await original(encrypted)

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
        self.assertFalse(self.c.tested)
        self.notes = 256
        await self.tick()
        self.assertTrue(self.c.tested)
        self.c.probe.assert_any_await(True)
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
