"""Compare local controlled-wallet exports. Never print account or transaction data."""
import argparse
from collections import Counter
import json
from pathlib import Path
import sys


def require(ok, message):
    if not ok:
        raise ValueError(message)


def unique(pairs):
    result = dict(pairs)
    require(len(pairs) == len(result), 'duplicate JSON field')
    return result


def load(path):
    return json.loads(path.read_bytes(), object_pairs_hook=unique)


def rows(records):
    require(isinstance(records, list) and all(isinstance(r, dict) and r for r in records),
            'expected a list of nonempty objects')
    return Counter(json.dumps(row, sort_keys=True, allow_nan=False) for row in records)


def compare(publication, reference, restore, trace):
    require(publication['inventory_only'] is False and publication['anchors_checked'] is True
            and publication['capacity_checked'] is True, 'run the full publication check first')
    require(publication['target'] == reference['target'] == restore['target'], 'different recovery targets')
    require(reference['network'] == restore['network'] == publication['network'], 'different networks')
    require(restore['complete'] is True, 'wallet reports incomplete recovery')
    require(trace['cold_start'] is True and trace['old_services_offline'] is True,
            'missing isolation evidence')
    require(trace['prefix'] == publication['prefix'], 'different wallet route')
    for name in ('old_route_attempts', 'public_lookups'):
        require(type(trace[name]) is int and trace[name] == 0, 'unexpected traffic in ' + name)
    for product in ('history', 'details'):
        require(trace[product + '_sha256'] == publication[product]['sha256'], 'wrong ' + product + ' map')
    for name in ('history_queries', 'archive_queries', 'recent_queries'):
        require(type(trace[name]) is int and trace[name] > 0, 'no evidence for ' + name)
    wanted, actual = reference['accounts'], restore['accounts']
    require(isinstance(wanted, dict) and wanted and isinstance(actual, dict), 'missing account export')
    require(wanted.keys() == actual.keys(), 'discovery account set differs')
    counts = Counter()
    detail_heights = set()
    for account, expected in wanted.items():
        got = actual[account]
        require(type(expected['balance']) is int and type(got['balance']) is int
                and expected['balance'] == got['balance'], 'balance differs')
        for field, required in (('receipts', ('txid', 'index', 'amount', 'height')),
                                ('spends', ('txid', 'prev', 'index', 'height')),
                                ('unspent', ('txid', 'index', 'amount')),
                                ('details', ('txid', 'height', 'inputs', 'outputs', 'fee'))):
            before, after = rows(expected[field]), rows(got[field])
            for row in expected[field]:
                require(all(key in row for key in required), 'incomplete reference ' + field)
                if 'height' in required:
                    require(0 < row['height'] <= reference['target'], 'reference outside target')
                if field == 'details':
                    detail_heights.add(row['height'])
            require(all(n == 1 for n in before.values()), 'duplicate reference ' + field)
            missing, extra = (before - after).total(), (after - before).total()
            require(not (missing or extra), f'{field} differ ({missing} missing, {extra} extra)')
            counts[field] += before.total()
    boundary = publication['details']['unsealed_start']
    require(counts['receipts'] and counts['spends'] and detail_heights
            and min(detail_heights) < boundary <= max(detail_heights),
            'reference needs receipts, spends and historical and recent Details')
    return dict(target=publication['target'], prefix=publication['prefix'], accounts=len(wanted),
                counts=dict(counts), old_route_attempts=0, public_lookups=0, differences=0)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('publication', 'reference', 'restore', 'trace'):
        parser.add_argument('--' + name, type=Path, required=True)
    args = parser.parse_args()
    try:
        report = compare(**{key: load(path) for key, path in vars(args).items()})
    except (KeyError, TypeError, OSError, UnicodeError, json.JSONDecodeError):
        sys.exit('Invalid or incomplete local restore evidence')
    except ValueError as error:
        sys.exit(f'Restore comparison failed ({error})')
    print(json.dumps(report, indent=2))


if __name__ == '__main__':
    main()
