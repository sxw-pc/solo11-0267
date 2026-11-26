import unittest
from tempfile import TemporaryDirectory
from pathlib import Path

from jobclaim import segments
from jobclaim.store import connect, replay, run


class ScoreTest(unittest.TestCase):
    def test_compaction_changes_publication_and_loses_raw_information(self):
        a, b, suffix = (segments.compact(block) for block in ([10, -5], [7, -5], [4]))
        self.assertEqual(a['mapping'], b['mapping'])
        self.assertNotEqual(a['digest'], b['digest'])
        with TemporaryDirectory() as root:
            path = Path(root) / 'score.sqlite'
            db = connect(path)
            try:
                def request(module, event, op, **fields):
                    return run(db, module, dict(event_id=event, op=op, job='j', **fields))
                self.assertEqual(request('score', 'before', 'advance')['decision'], 'score_segment_missing')
                self.assertEqual(request('segments', 'arrive', 'receive', slot=0, summary=a)['decision'], 'score_segment_received')
                self.assertEqual(request('score', 'prefix', 'advance')['score'], 2)
                self.assertEqual(request('segments', 'conflict', 'receive', slot=0, summary=b)['decision'], 'score_segment_conflict')
                self.assertEqual(request('score', 'early', 'publish', expected_slots=2)['decision'], 'score_not_ready')
                request('segments', 'suffix-arrive', 'receive', slot=1, summary=suffix)
                self.assertEqual(request('score', 'suffix', 'advance')['score'], 6)
                self.assertEqual(request('score', 'done', 'publish', expected_slots=2), {'decision': 'score_published', 'score': 6, 'records': 3})
            finally:
                db.close()
            self.assertEqual(replay(path), {'decisions': 8, 'verified': True, 'divergences': []})
