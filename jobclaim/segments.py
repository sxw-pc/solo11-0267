"""Offline worker encoder and registry for legacy job scoring blocks."""
import hashlib
import json

from .store import one

SCHEMA = """
CREATE TABLE IF NOT EXISTS score_segments(job TEXT, slot INTEGER, digest TEXT, length INTEGER, mapping TEXT,
    PRIMARY KEY(job,slot));
CREATE TABLE IF NOT EXISTS score_evidence(job TEXT, slot INTEGER, digest TEXT, length INTEGER, net INTEGER, peak INTEGER,
    PRIMARY KEY(job,slot));
"""

ALARM_AT = 8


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


def attest(values):
    """Fixed-size migration evidence for one raw block, from the same trusted encoding.

    The digest matches compact(values), so the capsule attests the same raw block the
    center already registered; net and peak are the ordered connection state the new
    cross-block rule needs. Only the worker ever touches the raw adjustments.
    """
    if not isinstance(values, list) or not values or any(type(value) is not int for value in values):
        raise ValueError('expected a non-empty list of integer adjustments')
    data = json.dumps(values, separators=(',', ':')).encode('utf-8')
    total, peak = 0, 0
    for delta in values:
        total += delta
        peak = max(peak, total)
    return {'length': len(values), 'digest': hashlib.sha256(data).hexdigest(), 'net': total, 'peak': peak}


def connect(state, proof):
    """Ordered connection of the running (total, peak) breakpoint with one evidence capsule.

    Net sums alone cannot tell [+10,-5] from [-5,+10], and per-block peaks alone miss
    two consecutive +4 blocks; the composed (total, peak) pair catches both and is
    exactly the resumable breakpoint state.
    """
    total, peak = state
    return total + proof['net'], max(peak, total + proof['peak'])


def handle(db, command):
    op = command['op']
    if op == 'receive':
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
    if op == 'attest':
        job, slot, proof = command['job'], command['slot'], command.get('proof')
        if not isinstance(proof, dict) or sorted(proof) != ['digest', 'length', 'net', 'peak']:
            return {'decision': 'score_evidence_invalid'}
        digest, length, net, peak = (proof[key] for key in ('digest', 'length', 'net', 'peak'))
        if (type(slot) is not int or slot < 0 or type(length) is not int or length <= 0
                or type(net) is not int or type(peak) is not int or peak < 0 or peak < net
                or not isinstance(digest, str) or len(digest) != 64 or any(c not in '0123456789abcdef' for c in digest)):
            return {'decision': 'score_evidence_invalid'}
        segment = load(db, job, slot)
        if segment is None:
            return {'decision': 'score_evidence_orphan', 'slot': slot}
        if segment['digest'] != digest or segment['length'] != length:
            return {'decision': 'score_evidence_mismatch', 'slot': slot}
        old = evidence(db, job, slot)
        if old:
            seen = old['digest'] == digest and old['length'] == length and old['net'] == net and old['peak'] == peak
            return {'decision': 'score_evidence_seen' if seen else 'score_evidence_conflict'}
        db.execute('INSERT INTO score_evidence VALUES(?,?,?,?,?,?)', (job, slot, digest, length, net, peak))
        return {'decision': 'score_evidence_received', 'slot': slot}
    return {'decision': 'unknown_operation'}


def load(db, job, slot):
    return one(db, 'SELECT * FROM score_segments WHERE job=? AND slot=?', (job, slot))


def evidence(db, job, slot):
    return one(db, 'SELECT * FROM score_evidence WHERE job=? AND slot=?', (job, slot))
