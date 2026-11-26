"""Offline consumer pickup and return of committed job artifacts."""
from .store import one

SCHEMA = """
CREATE TABLE IF NOT EXISTS output_pickups(
    id TEXT PRIMARY KEY, job TEXT NOT NULL, receipt TEXT NOT NULL,
    consumer TEXT NOT NULL, taken_at INTEGER NOT NULL, until_at INTEGER NOT NULL,
    returned_at INTEGER
);
"""


def handle(db, command):
    operation = command['op']
    identity = command['id']
    at = command['at']
    if operation == 'take':
        consumer, until = command['consumer'], command['until']
        if not consumer or at >= until or one(db, 'SELECT id FROM output_pickups WHERE id=?', (identity,)):
            return {'decision': 'pickup_denied'}
        receipt = one(db, 'SELECT * FROM commit_receipts WHERE id=? AND job=?', (command['receipt'], command['job']))
        if not receipt or receipt['at'] > at or receipt['status'] != 'accepted':
            return {'decision': 'output_not_committed'}
        db.execute('INSERT INTO output_pickups VALUES(?,?,?,?,?,?,NULL)', (identity, receipt['job'], receipt['id'], consumer, at, until))
        return {'decision': 'output_picked_up', 'artifact': receipt['artifact'], 'digest': receipt['digest'], 'until': until}
    if operation == 'return':
        pickup = one(db, 'SELECT * FROM output_pickups WHERE id=? AND consumer=?', (identity, command['consumer']))
        if not pickup or not pickup['taken_at'] <= at < pickup['until_at'] or pickup['returned_at'] is not None:
            return {'decision': 'return_denied'}
        db.execute('UPDATE output_pickups SET returned_at=? WHERE id=?', (at, identity))
        return {'decision': 'output_returned'}
    return {'decision': 'unknown_operation'}
