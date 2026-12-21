#!/usr/bin/env python3
"""Render and install the public transparent router.

The router owns no API version. It is a shell (site, internal listener,
catch-all 404, proxy errors) around one route file per wallet API version,
`tools/transparent/deploy/api/v<N>.caddy`. Each version's fleet keeps its own
router; the public router only sends `/v<N>/*` there. Adding a version is one
more file and one `apply`; retiring one replaces its file with a stub.

The route files are inlined, so an install is one validated file swap with
rollback on a failed reload (`caddy_swap_command` in transparent-live-fleet.py).
`--withdraw vN` answers that prefix 503 without touching the others.

Config (JSON): public_host, router_host, ssh_key, known_hosts, and optional
internal_listen and router_file. Set transparent_v2 to the candidate History
and Details listeners. Keep the current aliases until retire_current.
"""
import argparse
import importlib.util
import ipaddress
import json
from pathlib import Path
import re
import shlex
import subprocess
import sys

HERE = Path(__file__).resolve().parent
ROUTES = HERE.parent / 'deploy/api'
ADDRESS = re.compile(r'[A-Za-z0-9_.:-]+')
VERSION_FILE = re.compile(r'(v[1-9][0-9]*)\.caddy')
# Canonical public prefix of a wallet API version, served beside `/v<N>/`.
CANONICAL = {'v2': 'transparent/v1'}


def prefixes(version):
    return [version] + ([CANONICAL[version]] if version in CANONICAL else [])


def live_fleet():
    spec = importlib.util.spec_from_file_location('transparent_live_fleet', HERE / 'transparent-live-fleet.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def version_routes(directory, withdrawn=()):
    """`(version, text)` for each route file, in version order.

    A file may only handle paths under its own prefix or that version's
    canonical prefix, so one version's file can never shadow another's.
    """
    found = {}
    for path in Path(directory).iterdir():
        match = VERSION_FILE.fullmatch(path.name)
        if not match:
            raise ValueError(f'unexpected route file {path.name}')
        version = match[1]
        text = path.read_text()
        for line in text.splitlines():
            stripped = line.strip()
            if stripped.startswith('handle') and not any(
                    stripped.startswith(f'handle /{prefix}/') for prefix in prefixes(version)):
                raise ValueError(f'{path.name} handles a path outside /{version}/: {stripped}')
        found[version] = text
    unknown = set(withdrawn) - set(found)
    if unknown:
        raise ValueError(f'no route file to withdraw for {sorted(unknown)}')
    for version in withdrawn:
        found[version] = f'# {version} withdrawn by an operator.\n' + ''.join(
            f'handle /{prefix}/* {{\n\theader Retry-After 1\n\trespond "transparent {version} maintenance" 503\n}}\n'
            for prefix in prefixes(version))
    return sorted(found.items(), key=lambda item: int(item[0][1:]))


def candidate_routes(config, current):
    """Mount only wallet operations on dedicated private query listeners."""
    if set(config) != {'history', 'details'}:
        raise ValueError('transparent_v2 requires history and details listeners')
    routes = []
    for product, operations in [('history', ('shards', 'filters/shards')), ('details', ('txid',))]:
        address = config[product]
        host, _, port = address.partition(':')
        ip = ipaddress.IPv4Address(host)
        if not ((ip.is_private or ip.is_loopback) and not ip.is_unspecified and not ip.is_multicast
                and re.fullmatch(r'[1-9][0-9]{0,4}', port) and int(port) <= 65535):
            raise ValueError('candidate needs a private IP and port')
        if address in re.findall(r'(?m)^\s*reverse_proxy\s+(\S+)', current):
            raise ValueError('candidate cannot share a current upstream')
        paths = ' '.join(f'/transparent/v2/{op} /transparent/v2/{op}/*' for op in operations)
        routes.append(f"""@candidate_{product} path {paths}
handle @candidate_{product} {{
    uri replace /transparent/v2 /transparent/v1 1
    reverse_proxy {address} {{
        header_up Host {{upstream_hostport}}
    }}
}}""")
    return '\n'.join(routes)


def render(config, directory=ROUTES, withdrawn=()):
    host = config['public_host']
    internal = config.get('internal_listen')
    if not ADDRESS.fullmatch(host) or internal and not ADDRESS.fullmatch(internal):
        raise ValueError('invalid router addresses')
    body = ['\trequest_body {\n\t\tmax_size 1MB\n\t}']
    versions = dict(version_routes(directory, withdrawn))
    if 'transparent_v2' in config:
        if 'v2' not in versions:
            raise ValueError('missing current route file')
        # Check against the actual live destinations even during withdrawal.
        current = (Path(directory) / 'v2.caddy').read_text()
        next_routes = candidate_routes(config['transparent_v2'], current)
        if config.get('retire_current', False):
            if config['retire_current'] is not True or 'v2' in withdrawn:
                raise ValueError('invalid retirement')
            versions['v2'] = '# Retired Transparent v1\n' + ''.join(f'handle /{prefix}/* {{\n\trespond 410\n}}\n'
                                     for prefix in prefixes('v2'))
        if config.get('withdraw_candidate', False):
            if config['withdraw_candidate'] is not True or config.get('retire_current'):
                raise ValueError('invalid withdrawal')
            next_routes = 'handle /transparent/v2/* {\n\theader Retry-After 1\n\trespond 503\n}'
        versions['candidate'] = next_routes
    elif 'retire_current' in config or 'withdraw_candidate' in config:
        raise ValueError('candidate listeners required')
    for version, text in versions.items():
        body += ['\t' + line if line else line for line in text.rstrip('\n').split('\n')]
    body += ['\thandle {\n\t\trespond 404\n\t}', live_fleet().ROUTER_PROXY_ERRORS.rstrip('\n')]
    sites = [host] + (['http://' + internal] if internal else [])
    return '{\n\tservers {\n\t\tmetrics\n\t}\n}\n' + '\n'.join(site + ' {\n' + '\n'.join(body) + '\n}\n' for site in sites)


def swap_command(target, text):
    # An older request must not drop an active route or undo retirement.
    commands = []
    for marker in ('/transparent/v2/', '# Retired Transparent v1'):
        if marker not in text:
            commands.append(f'if grep -Fq {shlex.quote(marker)} {shlex.quote(target)}; then '
                            'echo "refusing stale Transparent configuration" >&2; exit 1; fi')
    commands.append(live_fleet().caddy_swap_command(target))
    return '\n'.join(commands)


def apply(config, text):
    command = swap_command(config.get('router_file', '/etc/caddy/Caddyfile'), text)
    ssh = ['ssh', '-i', config['ssh_key'], '-o', 'BatchMode=yes', '-o', 'IdentitiesOnly=yes',
           '-o', 'StrictHostKeyChecking=yes', '-o', 'UserKnownHostsFile=' + config['known_hosts'],
           '-o', 'ConnectTimeout=10', 'root@' + config['router_host'], command]
    subprocess.run(ssh, input=text.encode(), check=True, timeout=60)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split('\n\n')[0], allow_abbrev=False)
    parser.add_argument('action', choices=('render', 'apply'))
    parser.add_argument('--config', required=True, type=Path)
    parser.add_argument('--routes', type=Path, default=ROUTES)
    parser.add_argument('--provider-snippet', action='store_true',
                        help='render the candidate handlers for a standalone provider')
    parser.add_argument('--withdraw', action='append', default=[], metavar='vN')
    args = parser.parse_args(argv)
    config = json.loads(args.config.read_text())
    if args.provider_snippet:
        if args.action != 'render' or args.withdraw:
            parser.error('provider snippets support render only')
        print(candidate_routes(config['transparent_v2'], 'reverse_proxy 127.0.0.1:8092'))
        return
    text = render(config, args.routes, args.withdraw)
    if args.action == 'render':
        sys.stdout.write(text)
    else:
        apply(config, text)


if __name__ == '__main__':
    main()
