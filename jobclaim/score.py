"""Resume and publish the bounded legacy score using compacted worker segments."""
import json

from . import segments
from .store import one

SCHEMA = """
CREATE TABLE IF NOT EXISTS score_checkpoints(job TEXT PRIMARY KEY, next_slot INTEGER, score INTEGER, records INTEGER);
CREATE TABLE IF NOT EXISTS score_results(job TEXT PRIMARY KEY, score INTEGER, records INTEGER);
CREATE TABLE IF NOT EXISTS score_settlements(job TEXT PRIMARY KEY, contract TEXT, expected_slots INTEGER,
    boundary_slot INTEGER, boundary_score INTEGER, score INTEGER, alarm INTEGER, records INTEGER, evidence INTEGER);
"""

CONTRACTS = ('handoff', 'recheck')


def handle(db, command):
    op, job = command['op'], command['job']
    checkpoint = one(db, 'SELECT * FROM score_checkpoints WHERE job=?', (job,))
    if op in ('advance', 'publish') and one(db, 'SELECT job FROM score_results WHERE job=?', (job,)):
        return {'decision': 'score_already_published'}
    if op == 'advance':
        slot = checkpoint['next_slot'] if checkpoint else 0
        segment = segments.load(db, job, slot)
        if segment is None:
            return {'decision': 'score_segment_missing', 'slot': slot}
        before = checkpoint['score'] if checkpoint else 0
        after = json.loads(segment['mapping'])[before]
        count = (checkpoint['records'] if checkpoint else 0) + segment['length']
        db.execute('INSERT INTO score_checkpoints VALUES(?,?,?,?) ON CONFLICT(job) DO UPDATE SET next_slot=excluded.next_slot,score=excluded.score,records=excluded.records', (job, slot + 1, after, count))
        return {'decision': 'score_advanced', 'next_slot': slot + 1, 'score': after, 'records': count}
    if op == 'publish':
        if not checkpoint or command['expected_slots'] != checkpoint['next_slot']:
            return {'decision': 'score_not_ready'}
        db.execute('INSERT INTO score_results VALUES(?,?,?)', (job, checkpoint['score'], checkpoint['records']))
        return {'decision': 'score_published', 'score': checkpoint['score'], 'records': checkpoint['records']}
    if op == 'settle':
        return settle(db, command)
    return {'decision': 'unknown_operation'}


def replay_legacy(db, job, upto):
    """Re-run the recorded old progress from the retained capsules (breakpoint recovery)."""
    score, records = 0, 0
    for slot in range(upto):
        segment = segments.load(db, job, slot)
        if segment is None:
            return None, None, slot
        score = json.loads(segment['mapping'])[score]
        records += segment['length']
    return score, records, None


def receipt(row):
    return {'decision': 'score_settled', 'contract': row['contract'], 'boundary_slot': row['boundary_slot'],
            'boundary_score': row['boundary_score'], 'score': row['score'], 'alarm': bool(row['alarm']),
            'records': row['records'], 'evidence': row['evidence']}


def settle(db, command):
    """Migration settlement: re-run the old progress, fix one contract boundary, then
    write the transaction receipt for the signed contract."""
    job = command['job']
    contract, expected = command.get('contract'), command.get('expected_slots')
    if contract not in CONTRACTS or type(expected) is not int or expected <= 0:
        return {'decision': 'score_settlement_invalid'}
    existing = one(db, 'SELECT * FROM score_settlements WHERE job=?', (job,))
    if existing:
        if existing['contract'] == contract and existing['expected_slots'] == expected:
            return receipt(existing)
        return {'decision': 'score_settlement_conflict'}
    checkpoint = one(db, 'SELECT * FROM score_checkpoints WHERE job=?', (job,))
    boundary_slot = checkpoint['next_slot'] if checkpoint else 0
    if expected < boundary_slot:
        return {'decision': 'score_not_ready'}
    boundary_score, boundary_records, missing = replay_legacy(db, job, boundary_slot)
    if missing is not None:
        return {'decision': 'score_segment_missing', 'slot': missing}
    if checkpoint and (checkpoint['score'] != boundary_score or checkpoint['records'] != boundary_records):
        return {'decision': 'score_checkpoint_diverged', 'slot': boundary_slot}
    merged = one(db, 'SELECT COUNT(*) AS n FROM score_evidence WHERE job=?', (job,))['n']
    if contract == 'handoff':
        # The recorded checkpoint is the migration start; old blocks never raise the new
        # alarm, and online evidence must not rewrite the progress this contract honors.
        final, records = boundary_score, boundary_records
        for slot in range(boundary_slot, expected):
            segment = segments.load(db, job, slot)
            if segment is None:
                return {'decision': 'score_segment_missing', 'slot': slot}
            final = json.loads(segment['mapping'])[final]
            records += segment['length']
        alarm = False
    else:
        # Full recompute: every adjustment since job start, in order, under the new
        # semantics. Missing evidence stays pending and never silently downgrades.
        state, records = (0, 0), 0
        for slot in range(expected):
            proof = segments.evidence(db, job, slot)
            if proof is None:
                return {'decision': 'score_evidence_missing', 'slot': slot}
            segment = segments.load(db, job, slot)
            if segment is None or segment['digest'] != proof['digest']:
                return {'decision': 'score_evidence_mismatch', 'slot': slot}
            state = segments.connect(state, proof)
            records += proof['length']
        total, peak = state
        alarm = peak >= segments.ALARM_AT
        final = segments.limit(total)
    db.execute('INSERT INTO score_settlements VALUES(?,?,?,?,?,?,?,?,?)',
               (job, contract, expected, boundary_slot, boundary_score, final, int(alarm), records, merged))
    return {'decision': 'score_settled', 'contract': contract, 'boundary_slot': boundary_slot,
            'boundary_score': boundary_score, 'score': final, 'alarm': alarm, 'records': records, 'evidence': merged}
