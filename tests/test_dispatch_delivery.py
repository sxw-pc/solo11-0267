import json
from pathlib import Path
import tempfile
import unittest

from jobclaim.store import connect, one, replay, run


class DispatchDeliveryTest(unittest.TestCase):
    def test_public_ledger_capacity_and_output_pickup(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'state.sqlite'
            db = connect(path)
            fixture = json.loads(Path('fixtures/path.json').read_text(encoding='utf-8'))
            for command in fixture:
                run(db, command['command'], command['input'])
            receipt = one(db, 'SELECT * FROM commit_receipts')
            self.assertIsNotNone(receipt)
            pickup = dict(op='take', event_id='pickup', id='pickup', job=receipt['job'], receipt=receipt['id'], consumer='reader', at=receipt['at']+1, until=receipt['at']+3)
            self.assertEqual(run(db, 'delivery', {**pickup, 'at': receipt['at']-1, 'event_id': 'too-soon'})['decision'], 'output_not_committed')
            result = run(db, 'delivery', pickup)
            self.assertEqual(result['artifact'], receipt['artifact'])
            self.assertEqual(run(db, 'delivery', dict(op='return', event_id='return', id='pickup', consumer='reader', at=receipt['at']+2))['decision'], 'output_returned')
            registered = dict(op='job-register', event_id='demo-job', id='dispatch-job', uid='dispatch', idx=0, input_version=1, max_parallel=2)
            self.assertEqual(run(db, 'attempt', registered)['decision'], 'job_registered')
            self.assertEqual(run(db, 'dispatch', dict(op='lane', id='north', event_id='north', capacity=2))['decision'], 'lane_opened')
            def book(identity, start, stop, seats):
                return run(db, 'dispatch', dict(op='book', event_id=identity, id=identity, lane='north', job='dispatch-job', earliest=start, latest=stop, seats=seats))
            self.assertEqual(book('early', 0, 5, 1)['decision'], 'lane_booked')
            self.assertEqual(book('late', 5, 10, 1)['decision'], 'lane_booked')
            self.assertEqual(book('span', 0, 10, 1)['decision'], 'lane_booked')
            self.assertEqual(book('overflow', 0, 10, 1), {'decision': 'lane_saturated', 'at': 0})
            db.close()
            self.assertTrue(replay(path)['verified'])
