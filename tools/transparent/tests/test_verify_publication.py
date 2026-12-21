"""A private restore needs every old archive as well as the recent tail."""
import json
import unittest

from tools.transparent.scripts.verify_publication import DETAILS, GENESIS, digest, verify


SCHEMA = 'transparent-shard-v13'


def encode(value):
    return json.dumps(value).encode()


def entry(number, start, end, sealed=True):
    return dict(shard_id=number, start_height=start, end_height=end, sealed=sealed,
                geometry='test', manifest_digest='ab' * 32,
                parent_block_hash=GENESIS if start == 1 else f'{max(0, start - 1):064x}',
                terminal_block_hash=f'{end:064x}')


class Publication(unittest.TestCase):
    def setUp(self):
        chain = dict(network='main', genesis_hash=GENESIS)
        self.root = dict(chain, base_parent=GENESIS, seal={}, geometry='test', start_height=1, max_archive_shards=3)
        self.anchors = {str(i): f'{i:064x}' for i in range(1, 9)} | {'0': GENESIS}
        self.history = dict(chain, start_height=0, profile='test',
                            shards=[entry(0, 0, 5), entry(1, 6, 8, False)])
        self.details = dict(chain, start_height=1, first_shard_id=0, seal={}, schema=DETAILS,
                            shards=[entry(0, 1, 4), entry(1, 5, 7), entry(2, 6, 8, False)])

    def check(self, target=8, **override):
        files = {}
        for key, schema, data in [('', SCHEMA, self.history), ('txid/', DETAILS, self.details)]:
            raw = encode(data)
            files[key + 'shards'] = raw
            init = {name: data[name] for name in ('network', 'genesis_hash', 'start_height')}
            init.update(schema=schema, map_sha256=digest(raw), covered_through=8,
                        shards=len(data['shards']), profile='test')
            files[key + ('init' if key else 'shards/init')] = encode(init)
        files['filters/shards'] = files['shards']
        split = self.details.copy()
        archives = split.pop('shards')[:]
        recent = archives.pop()
        chunk = encode(dict(schema=DETAILS, base_shard_id=0, shards=archives))
        files['txid/map/0/' + digest(chunk)] = chunk
        files['txid/map'] = encode(dict(split, recent=recent, unsealed_start=8, chunk_shards=32,
                                        archives=len(archives), chunks=[dict(start_height=1, sha256=digest(chunk))]))
        files.update(override)
        return verify(files.__getitem__, SCHEMA, target, self.root, 1, self.anchors)

    def test_recent_overlap_and_archive_headroom(self):
        self.assertEqual(self.check()['details']['remaining_archives'], 1)
        self.root['max_archive_shards'] = 2
        with self.assertRaisesRegex(ValueError, 'capacity'):
            self.check()

    def test_missing_first_archive_fails_even_with_a_current_tail(self):
        self.details['start_height'] = 5
        self.details['shards'].pop(0)
        with self.assertRaisesRegex(ValueError, 'earliest'):
            self.check()

    def test_stale_mixed_or_wrong_chain(self):
        with self.assertRaisesRegex(ValueError, 'target'):
            self.check(9)
        with self.assertRaisesRegex(ValueError, 'filters'):
            self.check(**{'filters/shards': b'{}'})
        self.anchors['8'] = 'ff' * 32
        with self.assertRaisesRegex(ValueError, 'terminal'):
            self.check()

    def test_gaps_and_index_disagreement(self):
        with self.assertRaisesRegex(ValueError, 'recent Details'):
            self.check(**{'txid/map': encode(dict(self.details, recent=None))})
        self.history['shards'][1]['start_height'] += 1
        with self.assertRaisesRegex(ValueError, 'gap'):
            self.check()
