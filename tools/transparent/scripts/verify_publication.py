"""Check public Transparent directories against an independent target before a restore."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import sys
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, build_opener


GENESIS = '00040fe8ec8471911baa1db1266ea15dd06b4a8a5c453883c000b031973dce08'
NU8 = 3_685_000
DETAILS = 'transparent-txid-display-shard-v3'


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
    require(url.scheme == 'https' and url.hostname and not url.username and not url.password
            and not url.query and not url.fragment, 'use an HTTPS wallet base')
    client = build_opener(NoRedirect())

    def read(operation):
        with client.open(base.rstrip('/') + prefix + '/' + operation, timeout=20) as response:
            # Match the wallet's 8 MiB directory budget.
            limit = 8 << 20
            body = response.read(limit + 1)
            require(response.status == 200 and len(body) <= limit, 'invalid public directory response')
            return body
    return read


def directory(read, product, schema, start, target, anchors):
    raw = read(product + 'shards')
    data = json.loads(raw)
    init = json.loads(read(product + ('init' if product else 'shards/init')))
    require(init['schema'] == schema, 'unexpected schema for ' + (product or 'History'))
    require(digest(raw) == init['map_sha256'], 'map and init differ')
    for header in (init, data):
        require(header['network'] == 'main' and header['genesis_hash'] == GENESIS, 'wrong chain')
        require(header['start_height'] == start, 'missing earliest blocks')
    shards = data['shards']
    require(shards and init['shards'] == len(shards), 'incomplete inventory')
    previous = GENESIS if product else '0' * 64
    expected = start
    for index, shard in enumerate(shards):
        low, high = shard['start_height'], shard['end_height']
        require(shard['shard_id'] == index and high >= low, 'invalid shard order')
        require(re.fullmatch('[a-f0-9]{64}', shard['manifest_digest']), 'invalid manifest digest')
        if product and index == len(shards) - 1:
            # Recent Details deliberately overlap some sealed archives.
            require(shard['sealed'] is False and start <= low <= expected <= high, 'recent coverage gap')
        else:
            require(low == expected, 'gap or overlap')
            require(shard['parent_block_hash'] == previous, 'broken shard ancestry')
            if product:
                require(shard['sealed'] is True, 'unsealed archive')
        previous = shard['terminal_block_hash']
        require(re.fullmatch('[a-f0-9]{64}', previous), 'invalid anchor')
        if anchors is not None:
            require(anchors.get(str(high)) == previous, 'unconfirmed terminal block')
            if low:
                require(anchors.get(str(low - 1)) == shard['parent_block_hash'], 'unconfirmed parent')
        expected = high + 1
    require(init['covered_through'] == expected - 1 and expected > target, 'target outside publication')
    if not product:
        require(read('filters/shards') == raw, 'filters and History differ')
        require(init['profile'] == data['profile'], 'History profile mismatch')
    return data, dict(schema=schema, start=start, end=expected - 1, anchor=previous,
                      shards=len(shards), sha256=digest(raw))


def verify(read, schema, target, root=None, reserve=1, anchors=None):
    require(target >= 1 and reserve >= 1, 'positive target and reserve required')
    _, history = directory(read, '', schema, 0, target, anchors)
    if anchors is not None and schema == 'transparent-shard-v12':
        require(history['end'] < NU8, 'v12 cannot recover NU8 history')
    full, details = directory(read, 'txid/', DETAILS, 1, target, anchors)
    recent = json.loads(read('txid/map'))
    for key in ('network', 'genesis_hash', 'schema', 'seal', 'start_height', 'first_shard_id'):
        require(recent[key] == full[key], 'Details header mismatch')
    archives = full['shards'][:-1]
    require(full['schema'] == DETAILS and full['first_shard_id'] == 0, 'missing Details archives')
    require(recent['recent'] == full['shards'][-1], 'recent Details mismatch')
    require(recent['archives'] == len(archives) and recent['chunk_shards'] == 32, 'wrong archive count')
    require(recent['unsealed_start'] == (archives[-1]['end_height'] + 1 if archives else 1),
            'wrong unsealed height')
    details['unsealed_start'] = recent['unsealed_start']
    require(len(recent['chunks']) == (len(archives) + 31) // 32, 'missing index chunk')
    for i, ref in enumerate(recent['chunks']):
        base = i * 32
        sha = ref['sha256']
        require(re.fullmatch('[a-f0-9]{64}', sha), 'bad index digest')
        raw = read(f'txid/map/{base}/{sha}')
        require(digest(raw) == sha, 'bad index bytes')
        chunk = json.loads(raw)
        require(chunk['schema'] == DETAILS and chunk['base_shard_id'] == base
                and chunk['shards'] == archives[base:base + 32]
                and ref['start_height'] == archives[base]['start_height'], 'wrong archive index')
    if root is not None:
        for key in ('network', 'genesis_hash', 'seal', 'start_height'):
            require(root[key] == full[key], 'wrong display root')
        require(root['base_parent'] == GENESIS, 'wrong Details base parent')
        require(all(entry['geometry'] == root['geometry'] for entry in full['shards']), 'wrong geometry')
        details['remaining_archives'] = root['max_archive_shards'] - len(archives)
        require(details['remaining_archives'] >= reserve, 'insufficient archive capacity')
    return dict(target=target, network='main', genesis=GENESIS, history=history, details=details,
                anchors_checked=anchors is not None, capacity_checked=root is not None)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--base', required=True)
    parser.add_argument('--prefix', required=True, choices=('/transparent/v1', '/transparent/v2', '/v2'))
    parser.add_argument('--history-schema', default='transparent-shard-v13')
    parser.add_argument('--target', type=int, required=True)
    parser.add_argument('--display-root', type=Path)
    parser.add_argument('--reserve', type=int, default=1, help='minimum free archive slots')
    parser.add_argument('--anchors', type=Path, help='independent JSON map of heights to block hashes')
    parser.add_argument('--inventory-only', action='store_true')
    args = parser.parse_args()
    if not args.inventory_only and not (args.display_root and args.anchors):
        parser.error('provide --display-root and --anchors or select --inventory-only')
    try:
        report = verify(reader(args.base, args.prefix), args.history_schema, args.target,
                        json.loads(args.display_root.read_bytes()) if args.display_root else None,
                        args.reserve, json.loads(args.anchors.read_bytes()) if args.anchors else None)
    except (TypeError, ValueError, KeyError, OSError) as error:
        sys.exit(f'Publication check failed ({error})')
    print(json.dumps(dict(report, prefix=args.prefix, inventory_only=args.inventory_only), indent=2))


if __name__ == '__main__':
    main()
