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
from wallet_pir_ops.deploy import recovery_activation as activation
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

    def test_first_activation_keeps_both_wallet_edges_closed_until_separate_cutovers(self):
        coord = {EDGE: coordinator(), PUBLISHER: (DEPLOY / 'publisher/publisher.example.json').read_text()}
        query = {EDGE: QUERY_EDGE, CONTROL: PROBE, QUERY: (DEPLOY / 'query-server/query-server.example.json').read_text()}
        coord.update(activation.files('publisher', coord.get))
        self.assertIn('/provider/recovery-witness/v1/', coord[EDGE])
        self.assertNotIn(recovery.WALLET_MATCHER, coord[EDGE])
        query.update(activation.files('query', query.get))
        self.assertEqual(query[EDGE], QUERY_EDGE)
        self.assertIn('recovery_witness', query[CONTROL])
        query.update(activation.files('query-edge', query.get))
        self.assertIn(recovery.WALLET_PATHS, query[EDGE])
        coord.update(activation.files('wallet-edge', coord.get))
        self.assertEqual(coord[EDGE].count(recovery.WALLET_MATCHER), 1)

    def test_disallow_drift_and_restore_only_the_reviewed_files(self):
        from unittest.mock import Mock
        from wallet_pir_ops.deploy.engine import DeployError
        live = {'/etc/' + EDGE: QUERY_EDGE, '/etc/' + CONTROL: PROBE,
                '/etc/' + QUERY: (DEPLOY / 'query-server/query-server.example.json').read_text()}
        original = live.copy()
        ex = Mock()
        ex.read.side_effect = lambda host, name: live.get(name)
        ex.write.side_effect = lambda host, name, data, mode: live.update({name: data.decode()})
        ex.remove.side_effect = lambda host, name: live.pop(name, None)
        step = activation.Activation(ex, 'query', '1' * 40)
        step.validate = Mock()
        step.run = Mock(return_value=recovery.QUERY_STATE)
        _, _, checksum = step.plan()
        live['/etc/' + CONTROL] += '# changed\n'
        with self.assertRaisesRegex(DeployError, 'plan changed'):
            step.apply(Mock(), checksum, False)
        ex.write.assert_not_called()
        live.update(original)
        step.apply(Mock(), checksum, False)
        marker = '/var/lib/pir-apm/recovery/query'
        self.assertRegex(live[marker], r'^[0-9a-f]{32}$')
        self.assertIn(recovery.PRODUCT, live['/etc/' + QUERY])
        live['/etc/' + CONTROL] += '# edited after activation\n'
        with self.assertRaisesRegex(DeployError, 'changed after'):
            step.apply(Mock(), checksum, True)
        live['/etc/' + CONTROL] = recovery.probe_config(PROBE)
        step.apply(Mock(), checksum, True)
        self.assertEqual(live[marker], 'off')
        self.assertEqual({k: v for k, v in live.items() if k.startswith('/etc/')}, original)

    def test_pinned_publisher_failure_always_resumes_the_compatibility_writer(self):
        from unittest.mock import Mock, call
        ex = Mock()
        step = activation.Activation(ex, 'publisher', '4' * 40)
        binary = step.release + '/pir-publisher'
        ex.read.return_value = 'ExecStartPre=/usr/bin/test /opt/wallet-pir/publisher/current/pir-publisher -ef ' + binary
        step.run = Mock(side_effect=[binary, 'auto-restart', 'active'])
        ex.systemctl.side_effect = [None, RuntimeError('start failed'), None]
        with self.assertRaisesRegex(RuntimeError, 'start failed'):
            step.restore_pinned(Mock())
        self.assertEqual(ex.systemctl.call_args_list[-1], call('coord', 'start', 'pir-v12-compat-publisher.service'))

    def test_startup_allows_only_the_old_and_the_prepared_release(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            guard = ('[Service]\nExecStartPre=/usr/bin/test ' + activation.CURRENT +
                     ' -ef ' + activation.RELEASES + '/111111111111/pir-publisher\n')
            rendered = activation.startup_files({activation.GUARD: guard}.get, '2' * 40)
            self.assertIn('PartOf=pir-publisher.service', rendered[activation.ORDER])
            self.assertIn('After=pir-publisher.service', rendered[activation.ORDER])
            command = rendered[activation.GUARD].split(" -ec '")[1].split("'")[0]
            command = command.replace(activation.CURRENT, str(root / 'current'))
            command = command.replace(activation.RELEASES, str(root))
            for digit in ('1', '2', '3'):
                binary = root / (digit * 12) / 'pir-publisher'
                binary.parent.mkdir()
                binary.touch()
                link = root / 'current'
                link.unlink(missing_ok=True)
                link.symlink_to(binary)
                result = subprocess.run(['/bin/sh', '-ec', command], timeout=5)
                self.assertEqual(result.returncode == 0, digit in ('1', '2'))
