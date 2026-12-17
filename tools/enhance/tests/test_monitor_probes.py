"""Exercise the monitor pull with local release archives and executable probes."""
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import subprocess
import tarfile
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]


def module(path):
    spec = importlib.util.spec_from_file_location(path.stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


monitor = module(ROOT / 'enhance/scripts/monitor-probes.py')
oracle = module(ROOT / 'deploy/check-history-oracle.py')


class Refresh(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        self.config = root / 'probes.json'
        self.active = root / 'active.json'
        self.config.write_text(json.dumps([
            dict(service='status', command=['/old/status', 'status', 'probe-live', '--cookie', '/old/cookie']),
            dict(service='transparent', command=['/old/history', '--cookie', '/old/cookie',
                 '--fixture', 'old', '--fixture-sha256', 'old', '--anchor-height', '7', '--anchor-hash', 'old']),
            dict(service='receiver', command=['/unchanged'])]))
        self.verified = False
        self.receipt = 12
        self.change = False
        self.reject = False
        self.bad_probe = ''
        self.fixture = json.dumps(dict(schema=oracle.SCHEMA, source_map_sha256='a'*64,
                                       provisional_frozen=False, tables=[{}]*4)).encode()
        self.pins = dict(schema=oracle.SCHEMA, map_sha256='a'*64, tables=4, anchor_height=8,
                         anchor_hash='c'*64, anchor_checked='node getblockhash',
                         fixture_sha256=hashlib.sha256(self.fixture).hexdigest())
        for context in (patch.multiple(monitor, CONFIG=self.config, ACTIVE=self.active,
                                       STATE=root, gh=self.github),
                        patch.dict(os.environ, CREDENTIALS_DIRECTORY=str(root))):
            context.start()
            self.addCleanup(context.stop)

    def github(self, *args):
        if args[0] == 'api':
            if 'artifacts?' in args[1]:
                return json.dumps({'artifacts': [
                    dict(id=n, expired=False, workflow_run=dict(id=n, head_branch='main'))
                    for n in [self.receipt, 999]]})
            return json.dumps(dict(event='workflow_dispatch', head_branch='main', conclusion='success',
                                   head_repository=dict(full_name=monitor.REPO),
                                   path='unrelated.yml' if args[1].endswith('/999') else '.github/workflows/deploy.yml'))
        if args[0] == 'attestation':
            self.assertIn('refs/heads/main', args)
            self.assertIn('d'*40, args)
            self.assertIn(monitor.REPO + '/.github/workflows/release.yml', args)
            self.assertIn('--deny-self-hosted-runners', args)
            if self.reject:
                raise subprocess.CalledProcessError(1, args)
            self.verified = True
            if self.change:
                self.receipt += 1
            return
        folder = Path(args[args.index('-D') + 1])
        if args[0] == 'run':
            self.assertEqual(args[2], str(self.receipt))
            (folder / 'revision').write_text('d'*40)
            return
        self.assertEqual(args[:3], ('release', 'download', 'build-' + 'd'*12))
        files = {'fixtures/transparent-history.json': self.fixture,
                 'fixtures/transparent-history.pins.json': json.dumps(self.pins).encode()}
        for name in ('pir-publisher', 'quality-canary'):
            reply = dict(phase='live_encrypted_probe', queries=1, correct=1) if name == 'pir-publisher' else dict(passed=True)
            if self.bad_probe == name:
                reply = dict(passed=False)
            files[name] = ("#!/bin/sh\nset -eu\ncase \"$*\" in *old/cookie*) exit 1;; esac\n"
                           + "echo '" + json.dumps(reply) + "'\n").encode()
        with tarfile.open(folder / 'pir-probe.tar.gz', 'w:gz') as bundle:
            for name, data in files.items():
                entry = tarfile.TarInfo('./' + name)
                entry.size = len(data)
                bundle.addfile(entry, io.BytesIO(data))

    def test_only_activate_after_both_checks_and_keep_prior_on_failure(self):
        monitor.update()
        self.assertTrue(self.verified)
        original = self.active.read_bytes()
        commands = json.loads(original)['commands']
        self.assertEqual(commands['status'][-1], '/old/cookie')
        self.assertIn(self.pins['fixture_sha256'], commands['transparent'])
        self.assertNotIn('--all', commands['transparent'])
        self.verified = False
        monitor.update()
        self.assertFalse(self.verified)
        for failed in ('pir-publisher', 'quality-canary'):
            self.receipt += 1
            self.bad_probe = failed
            with self.assertRaises(RuntimeError):
                monitor.update()
            self.assertEqual(original, self.active.read_bytes())
            self.assertTrue(Path(commands['status'][0]).exists())

    def test_refuse_unverified_bundle_or_superseded_deployment(self):
        self.reject = True
        with self.assertRaises(subprocess.CalledProcessError):
            monitor.update()
        self.reject = False
        self.change = True
        with self.assertRaises(RuntimeError):
            monitor.update()
        self.assertFalse(self.active.exists())

    def test_fixture_and_node_pins_must_match(self):
        oracle.check(self.fixture, self.pins)
        for change in [dict(map_sha256='b'*64), dict(anchor_checked='none'), dict(tables=3),
                       dict(fixture_sha256='1'*64), dict(schema='other')]:
            with self.assertRaises(ValueError):
                oracle.check(self.fixture, self.pins | change)
        self.pins['fixture_sha256'] = '1'*64
        with self.assertRaises(ValueError):
            monitor.update()
        self.assertFalse(self.active.exists())


if __name__ == '__main__':
    unittest.main()
