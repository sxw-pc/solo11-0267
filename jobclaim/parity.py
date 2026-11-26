"""Surviving XOR check sectors and executable checks against explicit captures."""

from functools import reduce
from operator import xor
import json

from . import blockdev
from .store import one, rows

SCHEMA = '''
CREATE TABLE IF NOT EXISTS block_witnesses(
    volume TEXT, id TEXT, sectors TEXT, payload TEXT, PRIMARY KEY(volume,id)
);
'''


def witnesses(db, volume):
    return [dict(row, sectors=json.loads(row['sectors'])) for row in rows(db,
        'SELECT id,sectors,payload FROM block_witnesses WHERE volume=? ORDER BY id', (volume,))]


def check(witness, values):
    return reduce(xor, (int(values[sector], 16) for sector in witness['sectors']), 0) == int(witness['payload'], 16)


def handle(db, request):
    volume = request['volume']
    op = request['op']
    if op == 'witness-list':
        return {'decision': 'witness_list', 'witnesses': witnesses(db, volume)}
    if op == 'witness-import':
        sectors, byte = request['sectors'], blockdev.decode(request['payload'])
        if not sectors or len(sectors) != len(set(sectors)) or byte is None:
            return {'decision': 'witness_denied'}
        inserted = db.execute('INSERT OR IGNORE INTO block_witnesses VALUES (?,?,?,?)',
            (volume, request['id'], json.dumps(sorted(sectors)), byte.hex())).rowcount
        return {'decision': 'witness_imported' if inserted else 'witness_denied'}
    if op != 'stripe-check':
        return {'decision': 'unknown_operation'}
    row = one(db, 'SELECT * FROM block_witnesses WHERE volume=? AND id=?', (volume, request['id']))
    if not row:
        return {'decision': 'witness_unknown'}
    row['sectors'] = json.loads(row['sectors'])
    captures = request['captures']
    if set(captures) != set(row['sectors']):
        return {'decision': 'stripe_evidence_incomplete'}
    values = {}
    for sector, capture in captures.items():
        sample = blockdev.readable(db, volume, capture)
        if not sample or sample['sector'] != sector:
            return {'decision': 'stripe_evidence_incomplete'}
        values[sector] = sample['payload']
    return {'decision': 'stripe_verified' if check(row, values) else 'stripe_mismatch', 'values': values}
