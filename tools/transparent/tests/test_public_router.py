#!/usr/bin/env python3
"""The public router shell: one route file per wallet API version.

The shell holds no version. Each committed `api/v<N>.caddy` is inlined in both
sites, a file may only handle its own prefix, a withdrawn version answers 503
on its prefix alone, and a retired version answers 410.
"""
from contextlib import ExitStack
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import importlib.util
import socket
import threading
import time
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[3]
spec = importlib.util.spec_from_file_location('public_router', ROOT / 'tools/transparent/scripts/transparent-public-router.py')
ROUTER = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ROUTER)

CONFIG = dict(public_host='pir.example', internal_listen='10.0.0.9:8080', router_host='10.0.0.9',
              ssh_key='key', known_hosts='known')


def routes(**files):
    tmp = tempfile.TemporaryDirectory()
    for name, text in files.items():
        (Path(tmp.name) / name).write_text(text)
    return tmp


class PublicRouterTests(unittest.TestCase):
    def test_committed_routes_retire_v1_and_proxy_v2(self):
        text = ROUTER.render(CONFIG)
        for site in ('pir.example {', 'http://10.0.0.9:8080 {'):
            self.assertIn(site, text)
        self.assertEqual(text.count('respond `{"error":"api_version_retired","retired":"/v1","use":"/v2"}` 410'), 2)
        # Each upstream is reached by the legacy `/v2/` and canonical
        # `/transparent/v1/` prefix in both sites, and by nothing else.
        self.assertEqual(text.count('reverse_proxy 10.142.0.18:8095'), 4)
        self.assertEqual(text.count('reverse_proxy 10.142.0.9:8080 {'), 4)
        self.assertEqual(text.count('handle /transparent/v1/txid/* {\n\t\treverse_proxy 10.142.0.18:8095'), 2)
        self.assertEqual(text.count('handle /transparent/v1/* {\n\t\treverse_proxy 10.142.0.9:8080 {'), 2)
        handled = sorted({line.strip() for line in text.splitlines() if line.strip().startswith('handle /')})
        self.assertEqual(handled, ['handle /transparent/v1/* {', 'handle /transparent/v1/txid/* {',
                                   'handle /v1/* {', 'handle /v2/* {', 'handle /v2/txid/* {'])
        # Versions come in numeric order and before the catch-all.
        self.assertLess(text.index('handle /v1/*'), text.index('handle /v2/txid/*'))
        self.assertLess(text.index('handle /v2/*'), text.index('\thandle {\n\t\trespond 404'))

    def deployment(self, retired=False):
        deploy = ROOT / 'tools/transparent/deploy'
        current = 'retired-transparent-v1.caddy' if retired else 'api/v2.caddy'
        return routes(**{'v2.caddy': (deploy / current).read_text(),
                         'v3.caddy': (deploy / 'transparent-v2.caddy').read_text()})

    def test_candidate_isolation_and_retirement(self):
        with self.deployment() as directory:
            text = ROUTER.render(CONFIG, directory, withdrawn=['v3'])
            self.assertNotIn('127.0.0.1:8190', text)
            self.assertIn('handle /transparent/v2/*', text)
            self.assertIn('10.142.0.9:8080', text)
            path = Path(directory) / 'v3.caddy'
            path.write_text(path.read_text().replace('127.0.0.1:8190', '10.142.0.9:8080'))
            with self.assertRaisesRegex(ValueError, 'share a current upstream'):
                ROUTER.render(CONFIG, directory)
        with self.deployment(retired=True) as directory:
            text = ROUTER.render(CONFIG, directory)
            self.assertNotIn('10.142.0.9:8080', text)
            self.assertIn('127.0.0.1:8190', text)
            self.assertEqual(text.count('respond 410'), 4)

    def test_stale_apply_cannot_remove_the_new_fleet_or_undo_retirement(self):
        with self.deployment() as directory, self.deployment(retired=True) as after:
            overlap = ROUTER.render(CONFIG, directory)
            retired = ROUTER.render(CONFIG, after)
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / 'Caddyfile'
            for installed, stale in ((overlap, ROUTER.render(CONFIG)), (retired, overlap)):
                target.write_text(installed)
                result = subprocess.run(['sh', '-c', ROUTER.swap_command(str(target), stale)],
                                        input=stale, text=True, capture_output=True)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn('refusing stale', result.stderr)
                self.assertEqual(target.read_text(), installed)

    @unittest.skipUnless(shutil.which('caddy'), 'requires Caddy')
    def test_real_requests_stay_on_one_fleet(self):
        class Backend(BaseHTTPRequestHandler):
            def do_GET(self):
                self.server.seen.append((self.command, self.path))
                self.send_response(self.server.status)
                self.end_headers()
                self.wfile.write(self.server.name.encode())

            do_POST = do_GET

            def log_message(self, *args):
                pass

        with ExitStack() as stack:
            def backend(name):
                server = ThreadingHTTPServer(('127.0.0.1', 0), Backend)
                server.name, server.seen, server.status = name, [], 200
                server.address = f'127.0.0.1:{server.server_port}'
                stack.callback(server.server_close)
                threading.Thread(target=server.serve_forever, kwargs={'poll_interval': 0.02}, daemon=True).start()
                stack.callback(server.shutdown)
                return server

            old, new = map(backend, ('old', 'new'))
            with socket.socket() as sock:
                sock.bind(('127.0.0.1', 0))
                port = sock.getsockname()[1]
            address = f'127.0.0.1:{port}'
            directory = stack.enter_context(self.deployment())
            text = ROUTER.render(dict(public_host=address), directory)
            text = text.replace(address + ' {', 'http://' + address + ' {').replace('127.0.0.1:8190', new.address)
            text = text.replace('10.142.0.9:8080', old.address).replace('10.142.0.18:8095', old.address)
            path = Path(stack.enter_context(tempfile.TemporaryDirectory())) / 'Caddyfile'
            path.write_text(text.replace('servers {', 'admin off\n\tservers {', 1))
            caddy = subprocess.Popen(['caddy', 'run', '--config', str(path)], stderr=subprocess.PIPE)
            stack.callback(caddy.stderr.close)
            stack.callback(caddy.wait, timeout=5)
            stack.callback(caddy.terminate)

            def request(prefix, operation, method='GET'):
                conn = HTTPConnection('127.0.0.1', port, timeout=3)
                try:
                    conn.request(method, prefix + operation)
                    reply = conn.getresponse()
                    return reply.status, reply.read().decode()
                finally:
                    conn.close()

            for _ in range(100):
                if caddy.poll() is not None:
                    self.fail(caddy.stderr.read().decode())
                try:
                    self.assertEqual(request('/transparent/v3', '/shards')[0], 404)
                    break
                except ConnectionRefusedError:
                    time.sleep(0.03)
            for prefix in ('/v2', '/transparent/v1'):
                self.assertEqual(request(prefix, '/shards/init'), (200, 'old'))
                self.assertEqual(request(prefix, '/txid/map'), (200, 'old'))
            candidate = '/transparent/v2'
            for operation in ('/shards', '/shards/init', '/filters/shards', '/filters/shards/0/filter',
                              '/shards/0/revisions/abc/manifest', '/shards/0/revisions/abc/setup/pages/0',
                              '/shards/0/revisions/abc/query/directory', '/shards/0/revisions/abc/query/pages-0',
                              '/txid/map', '/txid/init', '/txid/map/0/abc', '/txid/shards/0/revisions/abc/manifest',
                              '/txid/archive/shards/0/revisions/abc/query/directory-0',
                              '/txid/recent/shards/0/revisions/abc/setup/directory-0/0'):
                method = 'POST' if '/query/' in operation else 'GET'
                self.assertEqual(request(candidate, operation, method), (200, new.name))
                self.assertEqual(new.seen[-1], (method, '/transparent/v1' + operation))
            for path in ('/metrics', '/ready', '/control', '/shardsX'):
                self.assertEqual(request(candidate, path)[0], 404)
            new.status = 503
            self.assertEqual(request(candidate, '/shards'), (503, 'new'))
            self.assertEqual(len(old.seen), 4)
            self.assertEqual(request('/transparent/v1', '/shards'), (200, 'old'))
            new.status, old.status = 200, 503
            self.assertEqual(request(candidate, '/shards'), (200, 'new'))

    def test_a_new_version_is_one_more_file(self):
        v2 = (ROOT / 'tools/transparent/deploy/api/v2.caddy').read_text()
        with routes(**{'v2.caddy': v2, 'v10.caddy': 'handle /v10/* {\n\treverse_proxy 10.0.0.7:8080\n}\n',
                       'v3.caddy': 'handle /v3/* {\n\treverse_proxy 10.0.0.8:8080\n}\n'}) as tmp:
            text = ROUTER.render(CONFIG, tmp)
        self.assertLess(text.index('handle /v2/'), text.index('handle /v3/'))
        self.assertLess(text.index('handle /v3/'), text.index('handle /v10/'))

    def test_withdrawal_touches_one_prefix(self):
        text = ROUTER.render(CONFIG, withdrawn=['v2'])
        self.assertNotIn('10.142.0.9:8080', text)
        self.assertEqual(text.count('respond "transparent v2 maintenance" 503'), 4)
        self.assertEqual(text.count('handle /transparent/v1/* {\n\t\theader Retry-After 1'), 2)
        self.assertIn('api_version_retired', text)
        with self.assertRaisesRegex(ValueError, 'no route file to withdraw'):
            ROUTER.render(CONFIG, withdrawn=['v3'])

    def test_a_file_cannot_route_another_prefix(self):
        for name, text in (('v3.caddy', 'handle /v2/* {\n\trespond 200\n}\n'),
                           ('v3.caddy', 'handle /transparent/v1/* {\n\trespond 200\n}\n'),
                           ('v1.caddy', 'handle /transparent/v1/* {\n\trespond 200\n}\n'),
                           ('v2.caddy', 'handle /transparent/* {\n\trespond 200\n}\n'),
                           ('v3.caddy', 'handle {\n\trespond 200\n}\n'),
                           ('v3.conf', ''), ('routes.caddy', '')):
            with self.subTest(name=name, text=text), routes(**{name: text}) as tmp, self.assertRaises(ValueError):
                ROUTER.render(CONFIG, tmp)

    def test_invalid_addresses_refuse(self):
        for key in ('public_host', 'internal_listen'):
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, 'invalid router addresses'):
                ROUTER.render({**CONFIG, key: 'pir.example {\n\trespond 200'})

    def test_shell_adapts_with_caddy_when_available(self):
        caddy = shutil.which('caddy')
        if not caddy:
            self.skipTest('caddy is not installed')
        with tempfile.TemporaryDirectory() as tmp:
            for withdrawn in ([], ['v2']):
                with self.subTest(withdrawn=withdrawn):
                    path = Path(tmp) / 'Caddyfile'
                    path.write_text(ROUTER.render(CONFIG, withdrawn=withdrawn))
                    result = subprocess.run([caddy, 'adapt', '--adapter', 'caddyfile', '--config', str(path)],
                                            capture_output=True, text=True)
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertIn('/v1/*', result.stdout)


if __name__ == '__main__':
    unittest.main()
