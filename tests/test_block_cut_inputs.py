import json
from pathlib import Path
import tempfile
import unittest

from jobclaim.store import connect, replay, run

FIXTURE = Path(__file__).resolve().parents[1] / 'fixtures' / 'block_cut_inputs.json'


class BlockCutInputTests(unittest.TestCase):
    def test_individually_valid_stripe_reads_and_retired_capture(self):
        items = json.loads(FIXTURE.read_text(encoding='utf-8'))
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / 'vol.sqlite')
            db = connect(path)
            try:
                result = {item['input']['event_id']: run(db, item['command'], item['input']) for item in items}
                self.assertEqual(result['latest-x'], {'decision': 'stripe_verified', 'values': {'a':'01','b':'01'}})
                self.assertEqual(result['latest-y'], {'decision': 'stripe_verified', 'values': {'c':'00','d':'00'}})
                self.assertEqual(result['alternate-y'], {'decision': 'stripe_verified', 'values': {'c':'01','d':'01'}})
                self.assertEqual(result['alternate-y-retired'], {'decision': 'stripe_evidence_incomplete'})
                old = {row['id'] for row in result['scan-live']['captures']}
                added = {row['id'] for row in result['scan-extra-a0']['captures']}
                after = {row['id'] for row in result['scan-retired']['captures']}
                self.assertEqual(added - old, {'live-a0'})
                self.assertEqual(added - after, {'live-c1'})
                self.assertEqual([row['id'] for row in result['list-anchor']['witnesses']], ['x','y','z'])
            finally:
                db.close()
            self.assertEqual(replay(path), {'decisions':len(items), 'divergences':[], 'verified':True})

    def test_stripe_really_compares_bytes(self):
        db = connect(':memory:')
        self.addCleanup(db.close)
        items = json.loads(FIXTURE.read_text(encoding='utf-8'))
        for item in items:
            run(db, item['command'], item['input'])
        result = run(db, 'parity', {'op':'stripe-check', 'event_id':'mixed-x', 'volume':'vol-k',
                                    'id':'x', 'captures':{'a':'live-a1','b':'live-b0'}})
        self.assertEqual(result['decision'], 'stripe_mismatch')
