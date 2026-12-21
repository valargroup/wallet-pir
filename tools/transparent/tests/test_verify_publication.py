"""Offline tests for the public recovery-range check."""
import json
import unittest

from tools.transparent.scripts.verify_publication import DETAILS, GENESIS, HISTORY, digest, verify

CHAIN = {'network': 'main', 'genesis_hash': GENESIS}


def block_hash(height):
    return GENESIS if height == 0 else f'{height:064x}'


def entry(number, start, end, sealed=True):
    return {'shard_id': number, 'start_height': start, 'end_height': end, 'sealed': sealed,
            'manifest_digest': 'ab' * 32, 'terminal_block_hash': block_hash(end),
            'parent_block_hash': block_hash(start - 1) if start else '0' * 64}


class VerifyPublicationTests(unittest.TestCase):
    def setUp(self):
        self.history = CHAIN | {'start_height': 0, 'shards': [entry(0, 0, 5), entry(1, 6, 8, False)]}
        self.details = CHAIN | {'start_height': 1, 'first_shard_id': 0, 'seal': {}, 'schema': DETAILS,
                                'shards': [entry(0, 1, 4), entry(1, 5, 7), entry(2, 6, 8, False)]}
        self.root = CHAIN | {'start_height': 1, 'seal': {}, 'max_archive_shards': 3}

    def served(self):
        files = {}
        for init, shards, schema, data in (('shards/init', 'shards', HISTORY, self.history),
                                           ('txid/init', 'txid/shards', DETAILS, self.details)):
            raw = files[shards] = json.dumps(data).encode()
            files[init] = json.dumps({key: data[key] for key in ('network', 'genesis_hash', 'start_height')} | {
                'schema': schema, 'map_sha256': digest(raw), 'shards': len(data['shards']),
                'covered_through': data['shards'][-1]['end_height']}).encode()
        files['filters/shards'] = files['shards']
        index = {key: value for key, value in self.details.items() if key != 'shards'}
        *archives, recent = self.details['shards']
        chunks = []
        for base in range(len(archives)):
            raw = json.dumps({'shards': archives[base:base + 1]}).encode()
            files[f'txid/map/{base}/{digest(raw)}'] = raw
            chunks.append({'sha256': digest(raw)})
        files['txid/map'] = json.dumps(index | {
            'recent': recent, 'archives': len(archives), 'chunk_shards': 1, 'chunks': chunks,
            'unsealed_start': archives[-1]['end_height'] + 1}).encode()
        return files

    def refuses(self, message, files=None, **options):
        with self.assertRaisesRegex(ValueError, message):
            verify((files or self.served()).__getitem__, **({'target': 8} | options))

    def test_a_complete_publication_passes_and_names_the_skipped_checks(self):
        report = verify(self.served().__getitem__, 8)
        self.assertEqual((report['history']['end'], report['details']['end']), (8, 8))
        self.assertFalse(report['node_checked'] or report['capacity_checked'])
        report = verify(self.served().__getitem__, 8, block_hash, self.root)
        self.assertTrue(report['node_checked'] and report['capacity_checked'])
        self.assertEqual(report['details']['free_archive_slots'], 1)

    def test_a_dropped_first_archive_is_refused(self):
        self.details['shards'].pop(0)
        self.details.update(start_height=5, first_shard_id=1)
        self.refuses('Details starts at 5')

    def test_a_short_or_broken_range_is_refused(self):
        self.refuses('History ends at 8, below 9', target=9)
        self.history['shards'][1]['start_height'] = 7
        self.refuses('History shard 1 leaves a gap')

    def test_the_recent_details_shard_may_overlap_but_not_skip(self):
        self.details['shards'][2]['start_height'] = 9
        self.details['shards'][2]['end_height'] = 9
        self.refuses('Details shard 2 leaves a gap')

    def test_disagreeing_files_are_refused(self):
        files = self.served()
        self.refuses('filters and History', files | {'filters/shards': b'{}'})
        self.refuses('map and init differ', files | {'shards': files['shards'] + b' '})
        chunk = next(name for name in files if name.startswith('txid/map/1/'))
        self.refuses('index chunk 1', files | {chunk: b'{"shards": []}'})

    def test_an_old_schema_is_refused(self):
        files = self.served()
        init = json.loads(files['shards/init']) | {'schema': 'transparent-shard-v12'}
        self.refuses('serves transparent-shard-v12', files | {'shards/init': json.dumps(init).encode()})

    def test_another_chain_at_the_node_is_refused(self):
        self.refuses("History shard 1 ends off the node's chain at 8",
                     block_hash=lambda height: 'ff' * 32 if height == 8 else block_hash(height))

    def test_a_full_details_root_is_refused(self):
        self.root['max_archive_shards'] = 2
        self.refuses('0 free archive slots, not 1', root=self.root)


if __name__ == '__main__':
    unittest.main()
