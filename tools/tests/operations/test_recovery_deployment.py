"""Rendering uses local snapshots only, never live service credentials or SSH."""
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / 'tools/lib'))
from wallet_pir_ops.deploy import coordinator_edge, descriptors, recovery_witness as recovery, unified_edge
from wallet_pir_ops.query_role import combined, CONFIG

DEPLOY = ROOT / 'tools/deploy'
PROBE = ('query unit=wallet-pir-query.service asset=pir-query-server probe=http://127.0.0.1:8090 '
         'products=enhance,status,transparent_history,transaction_details,receiver\n')
PUBLISHER = 'wallet-pir/publisher.json'
QUERY = 'wallet-pir-query/query-server.json'
EDGE = 'caddy/Caddyfile'
CONTROL = 'wallet-pir/pirctl.conf'


def coordinator():
    text = coordinator_edge.render(coordinator_edge.TEMPLATE.read_text(), recovery.PROVIDER)
    return text.replace('\thandle /provider/enhance/v1/* {', '''\thandle /.well-known/pir-service-discovery {
        reverse_proxy 127.0.0.1:18080
    }
\thandle /provider/receiver/v1/* {
        reverse_proxy 127.0.0.1:18380
    }
\thandle /provider/enhance/v1/* {''')


QUERY_EDGE = recovery.QUERY + """ {
    @wallet path /enhance/v1/* /receiver/v1/* /v1/receiver/*
    handle @wallet {
        reverse_proxy 127.0.0.1:8090
    }
    handle {
        respond 404
    }
}
"""


class RecoveryDeployment(unittest.TestCase):
    def setUp(self):
        root = tempfile.TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.source = Path(root.name) / 'snapshot'
        self.output = Path(root.name) / 'candidate'

    def render(self, role, files):
        for name, text in files.items():
            path = self.source / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text)
        recovery.main([role, str(self.source), str(self.output)])
        for name, text in files.items():
            self.assertEqual((self.source / name).read_text(), text)
        self.assertEqual(self.output.stat().st_mode & 0o777, 0o700)
        if shutil.which('caddy'):
            subprocess.run(['caddy', 'adapt', '--config', str(self.output / EDGE),
                            '--adapter', 'caddyfile'], check=True, stdout=subprocess.DEVNULL, timeout=10)
        return (self.output / EDGE).read_text()

    def test_shared_publisher_preserves_other_sites_and_existing_products(self):
        base = (DEPLOY / 'publisher/publisher.example.json').read_text()
        other = 'another.example {\n    respond 404\n}\n'
        edge = self.render('coord', {PUBLISHER: base, EDGE: coordinator() + other})
        config = json.loads((self.output / PUBLISHER).read_text())
        product = config.pop('recovery_witness')
        self.assertEqual(config, json.loads(base))
        self.assertEqual(product['settings']['bind'], recovery.BIND)
        provider = (self.output / 'caddy/Caddyfile.provider').read_text()
        self.assertNotIn(recovery.WALLET_MATCHER, provider)
        self.assertIn('/provider/recovery-witness/v1/', provider)
        self.assertTrue(edge.endswith(other))
        self.assertEqual(edge.count('/provider/recovery-witness/v1/'), 1)
        self.assertIn('reverse_proxy https://' + recovery.QUERY, edge)
        self.assertNotIn('/recovery-witness/v1/health', edge)
        # A later unified edge update cannot silently remove this route.
        renewed = unified_edge.candidate(edge, coordinator_edge.TEMPLATE.read_text(),
                                         'https://' + recovery.PROVIDER)
        self.assertEqual(renewed.count(recovery.WALLET_MATCHER), 1)
        services = {'publisher': {'managed_products': ['recovery_witness'],
                                  'roles': {'server': [{}]}, 'exact_check': {}}}
        descriptors.publisher_ownership(services)

    def test_query02_has_an_isolated_cache_and_encrypted_probe(self):
        base = (DEPLOY / 'query-server/query-server.example.json').read_text()
        edge = self.render('query02', {QUERY: base, EDGE: QUERY_EDGE, CONTROL: PROBE})
        config = json.loads((self.output / QUERY).read_text())
        role = config.pop('recovery_witness')
        self.assertEqual(config, json.loads(base))
        self.assertEqual(role['settings']['publisher'], 'https://' + recovery.PROVIDER)
        self.assertEqual(role['settings']['state_dir'], recovery.QUERY_STATE)
        self.assertEqual((self.output / CONTROL).read_text(), PROBE.rstrip() + ',recovery_witness\n')
        self.assertIn(recovery.WALLET_PATHS, edge)
        self.assertNotIn('/provider/', edge)
        drop = self.output / 'systemd/system/wallet-pir-query.service.d/recovery-witness.conf'
        self.assertEqual(drop.read_text(), f'[Service]\nReadWritePaths={recovery.QUERY_STATE}\n')
        settings = json.loads((DEPLOY / 'query-server/query-node.example.json').read_text())
        settings['recovery_witness'] = True
        combined_role = combined(settings, release='/opt/query')
        self.assertEqual(json.loads(combined_role.files[CONFIG])['recovery_witness'], role)
        self.assertIn(recovery.QUERY_STATE, combined_role.directories)

    def test_refuses_the_wrong_host_network_or_ambiguous_input(self):
        with self.assertRaises(coordinator_edge.EdgeError):
            recovery.query_edge(coordinator())
        with self.assertRaises(ValueError):
            recovery.query_edge(recovery.query_edge(QUERY_EDGE))
        with self.assertRaises(ValueError):
            recovery.probe_config(PROBE * 2)
        with self.assertRaises(ValueError):
            recovery.query_product({'enabled': True, 'settings': {'genesis': [0] * 32}})
        with self.assertRaises(ValueError):
            recovery.candidate('status', self.source)
