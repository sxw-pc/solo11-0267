"""Resume and publish the bounded legacy score using compacted worker segments."""
import json

from . import segments
from .store import one

SCHEMA = """
CREATE TABLE IF NOT EXISTS score_checkpoints(job TEXT PRIMARY KEY, next_slot INTEGER, score INTEGER, records INTEGER);
CREATE TABLE IF NOT EXISTS score_results(job TEXT PRIMARY KEY, score INTEGER, records INTEGER);
"""


def handle(db, command):
    op, job = command['op'], command['job']
    checkpoint = one(db, 'SELECT * FROM score_checkpoints WHERE job=?', (job,))
    if one(db, 'SELECT job FROM score_results WHERE job=?', (job,)):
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
    return {'decision': 'unknown_operation'}
