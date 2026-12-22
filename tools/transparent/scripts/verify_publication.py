#!/usr/bin/env python3
"""Check that a public Transparent service covers the full recovery range.

Reads the History and Details maps from a wallet base and requires one unbroken
chain of shards from the first block through --target, with matching inits,
filters and archive index. A service that lost its oldest archive or stopped
short of the target still answers wallets, so only the maps show the loss.

With --rpc-url and --cookie, every shard boundary must also be the node's block.
With --display-root, the Details root must have --reserve free archive slots:
past its limit, each new archive drops the oldest one. The report names the
checks that did not run. It sends no PIR query.
"""
import argparse
import hashlib
import importlib.util
import json
from pathlib import Path
import re
import sys
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, build_opener

ROOT = Path(__file__).resolve().parents[3]
GENESIS = '00040fe8ec8471911baa1db1266ea15dd06b4a8a5c453883c000b031973dce08'
HISTORY = 'transparent-shard-v13'
DETAILS = 'transparent-txid-display-shard-v3'
# The wallet's directory budget.
MAP_BYTES = 8 << 20
# The wallet addresses Details index chunks by multiples of this shard count.
INDEX_CHUNK_SHARDS = 32
HASH = re.compile('[0-9a-f]{64}')


def require(condition, message):
    if not condition:
        raise ValueError(message)


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):
        raise ValueError('unexpected redirect')


def reader(base, prefix):
    url = urlsplit(base)
    require(url.scheme == 'https' and url.hostname and not url.username and not url.query and not url.fragment,
            'use an HTTPS wallet base')
    client = build_opener(NoRedirect())

    def read(path):
        with client.open(base.rstrip('/') + prefix + '/' + path, timeout=20) as response:
            body = response.read(MAP_BYTES + 1)
        require(len(body) <= MAP_BYTES, f'{path} exceeds the wallet budget')
        return body
    return read


def node(url, cookie):
    """`height -> block hash` at the operator's node."""
    path = ROOT / 'tools/enhance/scripts/transparent-canary-pins.py'
    spec = importlib.util.spec_from_file_location('transparent_canary_pins', path)
    pins = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(pins)
    return lambda height: pins.node_hash(url, cookie, height)


def coverage(product, init, raw, schema, start, target, block_hash):
    """The product's map and its report, once it covers `start..=target`."""
    data = json.loads(raw)
    require(init['schema'] == schema, f"{product} serves {init['schema']}, not {schema}")
    require(init['map_sha256'] == digest(raw), f'{product} map and init differ; retry if it just advanced')
    for header in (init, data):
        require(header['network'] == 'main' and header['genesis_hash'] == GENESIS, f'{product} is another chain')
        require(header['start_height'] == start, f"{product} starts at {header['start_height']}, not {start}")
    if product == 'Details':
        require(data['schema'] == DETAILS, 'unsupported Details map schema')
        require(data['first_shard_id'] == init['first_shard_id'] == 0, 'missing first Details shard')
    else:
        require(init['profile'] == data['profile'], 'History profile differs from init')
    shards = data['shards']
    require(shards and init['shards'] == len(shards), f'{product} shard count differs from its init')
    if product == 'Details' and block_hash:
        require(block_hash(0) == GENESIS, 'node has the wrong genesis')
    height, parent = start, GENESIS if start else '0' * 64
    # A recent shard can begin inside an archive. Only the node can
    # check that parent unless it coincides with a known boundary.
    parents = {start: parent}
    for index, shard in enumerate(shards):
        low, high = shard['start_height'], shard['end_height']
        name = f'{product} shard {index}'
        require(type(low) is int and type(high) is int and HASH.fullmatch(shard['parent_block_hash']),
                f'{name} has invalid boundaries')
        require(shard['shard_id'] == index and HASH.fullmatch(shard['manifest_digest']), f'{name} is malformed')
        if product == 'Details' and index == len(shards) - 1:
            # The recent Details shard reaches back over the newest archives.
            require(shard['sealed'] is False and start <= low <= height <= high, f'{name} leaves a gap')
            if low in parents:
                require(shard['parent_block_hash'] == parents[low], f'{name} has the wrong parent')
            elif block_hash:
                require(block_hash(low - 1) == shard['parent_block_hash'], f'{name} starts off the node chain')
        else:
            if product == 'Details':
                require(shard['sealed'] is True, f'{name} is an unsealed archive')
            require(low == height <= high and shard['parent_block_hash'] == parent, f'{name} leaves a gap')
        height, parent = high + 1, shard['terminal_block_hash']
        parents[height] = parent
        require(HASH.fullmatch(parent), f'{name} is malformed')
        if block_hash:
            require(block_hash(high) == parent, f'{name} ends off the node\'s chain at {high}')
    require(init['covered_through'] == height - 1, f'{product} init and map end apart')
    require(height > target, f'{product} ends at {height - 1}, below {target}')
    return data, {'schema': schema, 'start': start, 'end': height - 1, 'end_hash': parent,
                  'shards': len(shards), 'map_sha256': digest(raw)}


def split_index(read, full):
    """Requires the split Details index that wallets read to match the full map."""
    index = json.loads(read('txid/map'))
    archives, recent = full['shards'][:-1], full['shards'][-1]
    for key in ('network', 'genesis_hash', 'schema', 'seal', 'start_height', 'first_shard_id'):
        require(index[key] == full[key], f'Details index differs from the map in {key}')
    size = INDEX_CHUNK_SHARDS
    require(index['chunk_shards'] == size, 'unsupported Details index chunk size')
    require(index['recent'] == recent and index['archives'] == len(archives)
            and index['unsealed_start'] == (archives[-1]['end_height'] + 1 if archives else full['start_height'])
            and len(index['chunks']) == -(-len(archives) // size), 'Details index differs from the map')
    for base, chunk in zip(range(0, len(archives), size), index['chunks']):
        require(chunk['start_height'] == archives[base]['start_height'] and HASH.fullmatch(chunk['sha256']),
                f'Details index chunk {base} has a wrong reference')
        raw = read(f"txid/map/{base}/{chunk['sha256']}")
        require(digest(raw) == chunk['sha256'], f'Details index chunk {base} has the wrong digest')
        data = json.loads(raw)
        require(data['schema'] == DETAILS and data['base_shard_id'] == base
                and data['shards'] == archives[base:base + size],
                f'Details index chunk {base} differs from the map')


def verify(read, target, block_hash=None, root=None, reserve=1):
    require(target >= 1 and reserve >= 1, 'target height and archive reserve must be positive')
    raw = read('shards')
    _, history = coverage('History', json.loads(read('shards/init')), raw, HISTORY, 0, target, block_hash)
    require(read('filters/shards') == raw, 'filters and History serve different maps; retry if one just advanced')
    full, details = coverage('Details', json.loads(read('txid/init')), read('txid/shards'), DETAILS, 1, target,
                             block_hash)
    split_index(read, full)
    if root is not None:
        for key in ('network', 'genesis_hash', 'seal', 'start_height'):
            require(root[key] == full[key], f'the display root is not the served one: {key} differs')
        require(root['base_parent'] == GENESIS, 'wrong Details root parent')
        require(all(shard['geometry'] == root['geometry'] for shard in full['shards']),
                'wrong Details root geometry')
        require(type(root['max_archive_shards']) is int, 'invalid archive limit')
        details['free_archive_slots'] = root['max_archive_shards'] - (len(full['shards']) - 1)
        require(details['free_archive_slots'] >= reserve,
                f"Details has {details['free_archive_slots']} free archive slots, not {reserve}")
    return {'target': target, 'history': history, 'details': details,
            'node_checked': block_hash is not None, 'capacity_checked': root is not None}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split('\n')[0])
    parser.add_argument('--base', required=True, help='wallet base URL, without the API prefix')
    parser.add_argument('--prefix', default='/transparent/v1')
    parser.add_argument('--target', type=int, required=True, help='height both products must cover')
    parser.add_argument('--rpc-url')
    parser.add_argument('--cookie', type=Path)
    parser.add_argument('--display-root', type=Path, help="the publisher's display-root.json")
    parser.add_argument('--reserve', type=int, default=1, help='free archive slots to require')
    args = parser.parse_args(argv)
    if (args.rpc_url is None) != (args.cookie is None):
        parser.error('--rpc-url and --cookie go together')
    try:
        report = verify(reader(args.base, args.prefix), args.target,
                        node(args.rpc_url, args.cookie) if args.rpc_url else None,
                        json.loads(args.display_root.read_bytes()) if args.display_root else None, args.reserve)
    except (KeyError, OSError, TypeError, ValueError) as error:
        print(f'{type(error).__name__}: {error}' if isinstance(error, KeyError) else error, file=sys.stderr)
        return 1
    print(json.dumps(report, indent=2))
    return 0


if __name__ == '__main__':
    sys.exit(main())
