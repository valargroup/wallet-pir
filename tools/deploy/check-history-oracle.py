"""Validate the reviewed History files before proposing or packaging them."""
import hashlib
import json
from pathlib import Path
import re
import runpy

SCHEMA = runpy.run_path(str(Path(__file__).resolve().parents[1] /
                            'enhance/scripts/transparent-canary-pins.py'))['SCHEMA']


def check(fixture, pins):
    data = json.loads(fixture)
    if not (data['schema'] == pins['schema'] == SCHEMA
            and data['provisional_frozen'] is False
            and pins['anchor_checked'] == 'node getblockhash'
            and type(pins['anchor_height']) is int and pins['anchor_height'] > 0
            and re.fullmatch('[0-9a-f]{64}', pins['anchor_hash'])
            and pins['tables'] == len(data['tables']) == 4
            and re.fullmatch('[0-9a-f]{64}', pins['map_sha256'])
            and data['source_map_sha256'] == pins['map_sha256']
            and hashlib.sha256(fixture).hexdigest() == pins['fixture_sha256']):
        raise ValueError('History fixture does not match verified node pins')


if __name__ == '__main__':
    check(Path('transparent-history.json').read_bytes(),
          json.loads(Path('transparent-history.pins.json').read_text()))
