"""Run the install against programs in a temporary folder."""
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.append(str(Path(__file__).with_name("devnet-lookups")))
import install  # noqa: E402


class InstallTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        root = Path(folder.name)
        names = {program.name for program in install.INSTALLED}
        self.staged, self.manifest = root / "staged", root / "pir-build.json"
        self.installed = [root / part / name for part in ("recovery", "lookups") for name in names]
        for program in [self.staged / name for name in names] + self.installed:
            program.parent.mkdir(exist_ok=True)
            program.write_text("new" if program.parent == self.staged else "old")
        self.manifest.write_text("old")
        self.restarts = []
        self.heights = dict.fromkeys(("receiver", "status", "enhance", "transparent", "recovery"), 101)
        for name, value in dict(STAGED=self.staged, INSTALLED=self.installed, MANIFEST=self.manifest,
                                SETTINGS=[], tip=lambda: 100, restart=self.restarts.append, PATIENCE=0.05).items():
            patcher = patch.object(install, name, value)
            patcher.start()
            self.addCleanup(patcher.stop)
        sleep = patch.object(install.time, "sleep")
        sleep.start()
        self.addCleanup(sleep.stop)

    def programs(self):
        """What the installed programs hold now."""
        return {program.read_text() for program in self.installed}

    def test_every_service_moves_to_the_new_build(self):
        with patch.object(install, "heights", lambda: self.heights):
            install.install("abc")
        self.assertEqual(self.programs(), {"new"})
        self.assertEqual(self.restarts, list(install.SERVICES))
        self.assertEqual(json.loads(self.manifest.read_text())["commit"], "abc")

    def test_an_older_recovery_pool_has_to_come_back_only_if_it_served_before(self):
        self.heights |= {"sapling": 0, "orchard": 0}
        with patch.object(install, "heights", lambda: self.heights):
            install.install("abc")
        self.assertEqual(self.programs(), {"new"})
        self.heights["orchard"] = 100
        with patch.object(install, "heights", lambda: self.heights):
            with self.assertRaisesRegex(RuntimeError, "recovery-devnet"):
                install.install("abc")

    def test_a_service_that_stays_at_the_old_block_restores_every_program(self):
        """The old answer at block 100 isn't proof that the restarted publisher works."""
        self.heights["transparent"] = 100
        with patch.object(install, "heights", lambda: self.heights):
            with self.assertRaisesRegex(RuntimeError, "pir-devnet-transparent"):
                install.install("abc")
        self.assertEqual(self.programs(), {"old"})
        tried = list(install.SERVICES)[:3]
        self.assertEqual(self.restarts, tried + tried)
        self.assertEqual(self.manifest.read_text(), "old")

    def test_refused_settings_stop_the_update_before_it_changes_anything(self):
        (self.staged / "pir-publisher").write_text("#!/bin/sh\nexit 1\n")
        (self.staged / "pir-publisher").chmod(0o755)
        with patch.object(install, "SETTINGS", [Path("publisher.json")]):
            with self.assertRaises(install.subprocess.CalledProcessError):
                install.install("abc")
        self.assertEqual((self.programs(), self.restarts), ({"old"}, []))


if __name__ == "__main__":
    unittest.main()
