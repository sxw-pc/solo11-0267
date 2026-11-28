import json
import unittest
from tempfile import TemporaryDirectory
from pathlib import Path

from jobclaim import segments
from jobclaim.store import connect, one, replay, run

ROOT = Path(__file__).resolve().parent.parent


class EvidenceAlgebraTest(unittest.TestCase):
    def test_attest_and_compact_share_the_trusted_encoding(self):
        for block in ([10, -5], [7, -5], [4]):
            proof, capsule = segments.attest(block), segments.compact(block)
            self.assertEqual(proof['digest'], capsule['digest'])
            self.assertEqual(proof['length'], capsule['length'])
        with self.assertRaises(ValueError):
            segments.attest([])

    def test_ordered_connection_keeps_peak_that_net_sum_loses(self):
        up, down_first, zero = segments.attest([10, -5]), segments.attest([-5, 10]), segments.attest([0])
        self.assertEqual(up['net'], down_first['net'])
        self.assertEqual(segments.connect(segments.connect((0, 0), up), zero), (5, 10))
        self.assertEqual(segments.connect(segments.connect((0, 0), down_first), zero), (5, 5))

    def test_connection_crosses_limit_that_single_blocks_do_not(self):
        four = segments.attest([4])
        self.assertLess(four['peak'], segments.ALARM_AT)
        self.assertEqual(segments.connect(segments.connect((0, 0), four), four), (8, 8))


class SettlementTest(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / 'score.sqlite'
        self.db = connect(self.path)
        self.addCleanup(lambda: self.db.close())

    def request(self, module, event, op, job='j', **fields):
        return run(self.db, module, dict(event_id=event, op=op, job=job, **fields))

    def receive(self, event, slot, block, job='j'):
        return self.request('segments', event, 'receive', job=job, slot=slot, summary=segments.compact(block))

    def attest(self, event, slot, block, job='j'):
        return self.request('segments', event, 'attest', job=job, slot=slot, proof=segments.attest(block))

    def settle(self, event, contract, job='j', slots=2):
        return self.request('score', event, 'settle', job=job, contract=contract, expected_slots=slots)

    def pending(self):
        return one(self.db, 'SELECT * FROM score_settlements WHERE job=?', ('j',)) is None

    def finish(self, decisions):
        self.db.close()
        self.assertEqual(replay(self.path), {'decisions': decisions, 'verified': True, 'divergences': []})

    def test_handoff_settles_from_recorded_checkpoint_and_ignores_evidence(self):
        self.receive('slot0', 0, [10, -5])
        self.assertEqual(self.request('score', 'adv0', 'advance')['score'], 2)
        self.receive('slot1', 1, [4])
        self.assertEqual(self.attest('proof0', 0, [10, -5])['decision'], 'score_evidence_received')
        settled = self.settle('settle', 'handoff')
        self.assertEqual(settled, {'decision': 'score_settled', 'contract': 'handoff',
                                   'boundary_slot': 1, 'boundary_score': 2, 'score': 6,
                                   'alarm': False, 'records': 3, 'evidence': 1})
        self.assertEqual(self.settle('settle-again', 'handoff'), settled)
        self.assertEqual(self.settle('settle-cross', 'recheck'), {'decision': 'score_settlement_conflict'})
        self.finish(7)

    def test_handoff_stays_pending_until_suffix_capsule_arrives(self):
        self.receive('slot0', 0, [10, -5])
        self.request('score', 'adv0', 'advance')
        self.assertEqual(self.settle('settle-early', 'handoff'), {'decision': 'score_segment_missing', 'slot': 1})
        self.assertTrue(self.pending())
        self.receive('slot1', 1, [4])
        settled = self.settle('settle', 'handoff')
        self.assertEqual(settled['score'], 6)
        self.assertEqual(settled['evidence'], 0)
        self.finish(5)

    def test_recheck_recomputes_full_history_and_never_downgrades(self):
        self.receive('slot0', 0, [10, -5])
        self.request('score', 'adv0', 'advance')
        self.receive('slot1', 1, [4])
        self.assertEqual(self.attest('proof-wrong', 0, [7, -5])['decision'], 'score_evidence_mismatch')
        self.assertEqual(self.settle('settle-early', 'recheck'), {'decision': 'score_evidence_missing', 'slot': 0})
        self.assertTrue(self.pending())
        self.assertEqual(self.attest('proof0', 0, [10, -5])['decision'], 'score_evidence_received')
        self.assertEqual(self.settle('settle-mid', 'recheck'), {'decision': 'score_evidence_missing', 'slot': 1})
        self.assertTrue(self.pending())
        self.assertEqual(self.attest('proof1', 1, [4])['decision'], 'score_evidence_received')
        settled = self.settle('settle', 'recheck')
        self.assertEqual(settled, {'decision': 'score_settled', 'contract': 'recheck',
                                   'boundary_slot': 1, 'boundary_score': 2, 'score': 7,
                                   'alarm': True, 'records': 3, 'evidence': 2})
        self.finish(9)

    def test_evidence_binds_slot_and_digest_rather_than_names(self):
        self.receive('slot0', 0, [10, -5])
        self.receive('slot1', 1, [4])
        self.assertEqual(self.attest('orphan', 5, [4])['decision'], 'score_evidence_orphan')
        self.assertEqual(self.attest('misplaced', 1, [10, -5])['decision'], 'score_evidence_mismatch')
        self.assertEqual(self.attest('substitute', 0, [7, -5])['decision'], 'score_evidence_mismatch')
        self.assertEqual(self.attest('proof0', 0, [10, -5])['decision'], 'score_evidence_received')
        self.assertEqual(self.attest('proof0-again', 0, [10, -5])['decision'], 'score_evidence_seen')
        forged = dict(segments.attest([10, -5]), peak=9)
        self.assertEqual(self.request('segments', 'forged', 'attest', slot=0, proof=forged)['decision'],
                         'score_evidence_conflict')
        shape = dict(segments.attest([4]))
        del shape['peak']
        self.assertEqual(self.request('segments', 'bad-shape', 'attest', slot=1, proof=shape)['decision'],
                         'score_evidence_invalid')
        extra = dict(segments.attest([4]), note='x')
        self.assertEqual(self.request('segments', 'extra-key', 'attest', slot=1, proof=extra)['decision'],
                         'score_evidence_invalid')
        self.assertEqual(self.settle('bad-contract', 'bogus'), {'decision': 'score_settlement_invalid'})
        self.finish(11)

    def test_order_swap_keeps_net_sum_but_not_alarm(self):
        for job, first in (('swap-a', [-5, 10]), ('swap-b', [10, -5])):
            self.receive(job + '-slot0', 0, first, job=job)
            self.receive(job + '-slot1', 1, [0], job=job)
            self.attest(job + '-proof0', 0, first, job=job)
            self.attest(job + '-proof1', 1, [0], job=job)
        low = self.settle('settle-a', 'recheck', job='swap-a')
        high = self.settle('settle-b', 'recheck', job='swap-b')
        self.assertEqual(low['score'], 5)
        self.assertEqual(high['score'], 5)
        self.assertFalse(low['alarm'])
        self.assertTrue(high['alarm'])
        self.finish(10)

    def test_cross_block_breach_needs_ordered_connection(self):
        self.receive('slot0', 0, [4])
        self.receive('slot1', 1, [4])
        self.attest('proof0', 0, [4])
        self.attest('proof1', 1, [4])
        settled = self.settle('settle', 'recheck')
        self.assertEqual(settled['alarm'], True)
        self.assertEqual(settled['score'], 7)
        self.finish(5)

    def test_settlement_recovers_across_center_restart(self):
        self.receive('slot0', 0, [10, -5])
        self.request('score', 'adv0', 'advance')
        self.receive('slot1', 1, [4])
        self.attest('proof0', 0, [10, -5])
        self.attest('proof1', 1, [4])
        self.db.close()
        self.db = connect(self.path)
        settled = self.settle('settle', 'recheck')
        self.assertEqual(settled['score'], 7)
        self.assertEqual(settled['alarm'], True)
        self.finish(6)

    def test_fixture_stream_reports_both_contracts_and_replays_clean(self):
        commands = json.loads((ROOT / 'fixtures' / 'score_handoff.json').read_text(encoding='utf-8'))
        results = {}
        for item in commands:
            results[item['input']['event_id']] = run(self.db, item['command'], item['input'])
        self.assertEqual(results['leg-publish'], {'decision': 'score_published', 'score': 6, 'records': 3})
        self.assertEqual(results['leg-settle'], {'decision': 'score_settled', 'contract': 'handoff',
                                                 'boundary_slot': 2, 'boundary_score': 6, 'score': 6,
                                                 'alarm': False, 'records': 3, 'evidence': 0})
        handoff = {'decision': 'score_settled', 'contract': 'handoff', 'boundary_slot': 1,
                   'boundary_score': 2, 'score': 6, 'alarm': False, 'records': 3, 'evidence': 1}
        self.assertEqual(results['hand-settle'], handoff)
        self.assertEqual(results['hand-settle-again'], handoff)
        self.assertEqual(results['hand-settle-cross'], {'decision': 'score_settlement_conflict'})
        self.assertEqual(results['rek-proof-wrong'], {'decision': 'score_evidence_mismatch', 'slot': 0})
        self.assertEqual(results['rek-settle-early'], {'decision': 'score_evidence_missing', 'slot': 0})
        self.assertEqual(results['rek-settle-mid'], {'decision': 'score_evidence_missing', 'slot': 1})
        self.assertEqual(results['rek-settle'], {'decision': 'score_settled', 'contract': 'recheck',
                                                 'boundary_slot': 1, 'boundary_score': 2, 'score': 7,
                                                 'alarm': True, 'records': 3, 'evidence': 2})
        self.finish(len(commands))


if __name__ == '__main__':
    unittest.main()
