"""Offline worker encoder and registry for legacy job scoring blocks."""
import hashlib
import json

from .store import one

SCHEMA = """
CREATE TABLE IF NOT EXISTS score_segments(job TEXT, slot INTEGER, digest TEXT, length INTEGER, mapping TEXT,
    PRIMARY KEY(job,slot));
"""


def limit(value):
    return min(7, max(0, value))


def compact(values):
    if not isinstance(values, list) or not values or any(type(value) is not int for value in values):
        raise ValueError('expected a non-empty list of integer adjustments')
    data = json.dumps(values, separators=(',', ':')).encode('utf-8')
    results = list(range(8))
    for delta in values:
        results = [limit(value + delta) for value in results]
    return {'length': len(values), 'digest': hashlib.sha256(data).hexdigest(), 'mapping': results}


def handle(db, command):
    if command['op'] != 'receive':
        return {'decision': 'unknown_operation'}
    job, slot, manifest = command['job'], command['slot'], command['summary']
    digest, length, mapping = (manifest[key] for key in ('digest', 'length', 'mapping'))
    if (type(slot) is not int or slot < 0 or type(length) is not int or length <= 0
            or not isinstance(digest, str) or len(digest) != 64 or any(c not in '0123456789abcdef' for c in digest)
            or not isinstance(mapping, list) or len(mapping) != 8 or any(type(v) is not int or not 0 <= v < 8 for v in mapping)):
        return {'decision': 'score_segment_invalid'}
    old = load(db, job, slot)
    if old:
        seen = old['digest'] == digest and old['length'] == length and json.loads(old['mapping']) == mapping
        return {'decision': 'score_segment_seen' if seen else 'score_segment_conflict'}
    db.execute('INSERT INTO score_segments VALUES(?,?,?,?,?)', (job, slot, digest, length, json.dumps(mapping)))
    return {'decision': 'score_segment_received', 'slot': slot}


def load(db, job, slot):
    return one(db, 'SELECT * FROM score_segments WHERE job=? AND slot=?', (job, slot))
