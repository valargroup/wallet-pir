"""Prepare a local configuration candidate for the shared publisher or Query 02.

Read a private copy of one host's /etc tree. Write changed files under a new
directory in the same layout. No SSH, installation, service restart or reload.
"""
import argparse
import json
from pathlib import Path

from . import coordinator_edge

PRODUCT = 'recovery_witness'
PROVIDER = 'enhance-pir.valargroup.dev'
QUERY = 'wallet-pir-query-02.valargroup.dev'
BIND = '127.0.0.1:18381'
PUBLISHER_STATE = '/srv/pir-publisher/recovery-witness'
QUERY_STATE = '/srv/wallet-pir-query/recovery-witness'
WALLET_PATHS = '/recovery-witness/v1/head /recovery-witness/v1/public/* /recovery-witness/v1/query'
WALLET_MATCHER = '@recovery_wallet path ' + WALLET_PATHS
WALLET_PROXY = f"""\t{WALLET_MATCHER}
\thandle @recovery_wallet {{
\t\treverse_proxy https://{QUERY} {{
\t\t\theader_up Host {QUERY}
\t\t}}
\t}}
"""


def query_product(receiver):
    """Both products follow the same Mainnet Ironwood tree on this host."""
    if receiver.get('enabled') is not True:
        raise ValueError('Query 02 requires the existing Receiver configuration')
    source = receiver['settings']
    genesis = bytes.fromhex('00040fe8ec8471911baa1db1266ea15dd06b4a8a5c453883c000b031973dce08')[::-1]
    if source['genesis'] != list(genesis) or source['activation_height'] != 3_428_143:
        raise ValueError('unexpected Mainnet genesis or Ironwood activation')
    return {'enabled': True, 'settings': {
        'publisher': f'https://{PROVIDER}', 'state_dir': QUERY_STATE,
        'genesis': source['genesis'], 'activation_height': source['activation_height'],
    }}


def insert_route(site, marker, route):
    if site.count(marker) != 1 or '/recovery-witness/' in site:
        raise ValueError('expected one existing route and no recovery routes')
    return site.replace(marker, route + marker)


def wallet_site(site):
    return insert_route(site, '\thandle /receiver/v1/* {', WALLET_PROXY)


def provider_edge(text):
    """Keep provider downloads on the discovery origin and the wallet API on its own site."""
    def provider(site):
        if 'handle /.well-known/pir-service-discovery {' not in site:
            raise ValueError('publisher origin lacks service discovery')
        return insert_route(site, '\thandle /provider/receiver/v1/* {',
                            '\thandle /provider/recovery-witness/v1/* {\n'
                            f'\t\treverse_proxy {BIND}\n\t}}\n')

    return coordinator_edge.replace_in_site(text, coordinator_edge.site_span(text, PROVIDER), provider)


def query_edge(text):
    def add_paths(site):
        marker = '@wallet path '
        if site.count(marker) != 1 or '/receiver/v1/' not in site or '/recovery-witness/' in site:
            raise ValueError('expected the five-product Query 02 wallet matcher')
        return site.replace(marker, marker + WALLET_PATHS + ' ')

    return coordinator_edge.replace_in_site(text, coordinator_edge.site_span(text, QUERY), add_paths)


def probe_config(text):
    """Only the unified component gains a probe. Keep the existing order."""
    lines = text.splitlines(keepends=True)
    matches = [i for i, line in enumerate(lines) if line.split()[:1] == ['query']]
    if len(matches) != 1:
        raise ValueError('expected one query component')
    index = matches[0]
    fields = lines[index].split()
    products = [field for field in fields if field.startswith('products=')]
    if ('unit=wallet-pir-query.service' not in fields or len(products) != 1
            or not any(field.startswith('probe=') for field in fields)):
        raise ValueError('expected a unified query probe')
    if set(products[0].removeprefix('products=').split(',')) != {
            'enhance', 'status', 'transparent_history', 'transaction_details', 'receiver'}:
        raise ValueError('expected five existing query products')
    lines[index] = lines[index].replace(products[0], products[0] + ',' + PRODUCT)
    return ''.join(lines)


def candidate(role, source):
    """Prepare only this host's config, Caddy site, writable path and local probe."""
    def read(path):
        return (source / path).read_text() if (source / path).exists() else None

    return render(role, read)


def render(role, read):
    """Read relative /etc paths, without persisting private input on the runner."""

    edge = 'caddy/Caddyfile'
    if role == 'coord':
        config, unit, state = 'wallet-pir/publisher.json', 'pir-publisher', PUBLISHER_STATE
        provider = provider_edge(read(edge))
        wallet = coordinator_edge.site_span(provider, coordinator_edge.UNIFIED_HOST)
        files = {'caddy/Caddyfile.provider': provider,
                 edge: coordinator_edge.replace_in_site(provider, wallet, wallet_site)}
    elif role == 'query02':
        config, unit, state = 'wallet-pir-query/query-server.json', 'wallet-pir-query', QUERY_STATE
        control = 'wallet-pir/pirctl.conf'
        files = {edge: query_edge(read(edge)), control: probe_config(read(control))}
    else:
        raise ValueError('unsupported recovery host')
    document = json.loads(read(config))
    if PRODUCT in document or document.get('receiver', {}).get('enabled') is not True:
        raise ValueError('expected a Receiver host without recovery witnesses')
    if role == 'coord':
        if not document.get('chain'):
            raise ValueError('missing shared chain configuration')
        document[PRODUCT] = {'enabled': True, 'settings': {
            'bind': BIND, 'data_dir': state, 'network': 'mainnet',
        }}
    else:
        if document.get('public_listen') != '127.0.0.1:8090':
            raise ValueError('unexpected Query 02 wallet listener')
        document[PRODUCT] = query_product(document['receiver'])
    files[config] = json.dumps(document, indent=2) + '\n'
    drop_in = f'systemd/system/{unit}.service.d/recovery-witness.conf'
    if read(drop_in) is not None:
        raise ValueError('recovery systemd configuration already exists')
    files[drop_in] = f'[Service]\nReadWritePaths={state}\n'
    return files


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('role', choices=['coord', 'query02'])
    parser.add_argument('source', type=Path, help="private snapshot of the host's /etc")
    parser.add_argument('output', type=Path, help='new candidate directory')
    args = parser.parse_args(argv)
    if args.output.resolve().is_relative_to(args.source.resolve()):
        parser.error('choose an output directory outside the snapshot')
    files = candidate(args.role, args.source)
    args.output.mkdir(mode=0o700)
    for name, content in files.items():
        path = args.output / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)
        path.chmod(0o600)


if __name__ == '__main__':
    main()
