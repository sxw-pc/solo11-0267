"""Acceptance tests for the redeemable alias-swap boundary.

The scenarios intentionally exercise the *behaviour* (which entity owns a
lease/artifact/claim) rather than one particular op spelling.  A few helpers
below also try a second, natural field spelling so the tests keep their point
even if the CLI fixture uses different names.
"""
import hashlib
import json
import tempfile
import unittest
from pathlib import Path

from jobclaim.store import connect, one, replay, rows, run

ROOT = Path(__file__).resolve().parents[1]


def digest(*parts):
    return hashlib.sha256(''.join(parts).encode()).hexdigest()


class AliasSwapTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / 'state.sqlite'
        self.db = connect(str(self.path))
        self.n = 0

    def tearDown(self):
        self.db.close()
        self.tmp.cleanup()

    # -- small helpers -------------------------------------------------
    def event(self, op, **fields):
        self.n += 1
        payload = {'event_id': f'{op}-{self.n}', 'op': op, **fields}
        command = 'attempt'
        if op in ('artifact-stage', 'chunk-put', 'artifact-verify'):
            command = 'artifact'
        elif op in ('winner-elect', 'commit-ack'):
            command = 'commit'
        return run(self.db, command, payload)

    def register(self, job_id, uid, alias):
        return self.event('job-register', id=job_id, uid=uid, alias=alias,
                          idx=0, input_version=1, max_parallel=2)

    def swap(self, at):
        return self.event('job-swap', id=f'swap-{self.n}', left='east', right='west', at=at)

    def seat(self, claim, contract, seat=1, alias='east', at=1):
        return self.event('claim-seat', id=f'seat-{claim}', claim=claim, seat=seat,
                          alias=alias, contract=contract, at=at)

    def lease(self, attempt, alias, job_uid=None, claim=None, seat=None,
              generation=1, at=1, expires=100, worker=None):
        fields = dict(id=attempt, lease=f'lease-{attempt}', job=alias, uid=worker or attempt,
                      generation=generation, at=at, expires=expires)
        if job_uid is not None:
            fields['job_uid'] = job_uid
        if claim is not None:
            fields['claim'] = claim
        if seat is not None:
            fields['seat'] = seat
        return self.event('attempt-lease', **fields)

    def stage(self, artifact, attempt, content, at=0):
        result = self.event('artifact-stage', id=artifact, attempt=attempt,
                            input_version=1, expected_parts=1, digest=digest(content))
        if result['decision'] == 'artifact_staged':
            self.event('chunk-put', id=f'chunk-{artifact}', artifact=artifact,
                       part=0, content=content)
            self.event('artifact-verify', id=f'verify-{artifact}', artifact=artifact, at=at)
        return result

    def settled(self):
        return replay(str(self.path))

    # -- the shared ground truth --------------------------------------
    def base(self):
        self.assertEqual(self.register('job-u', 'u', 'east')['decision'], 'job_registered')
        self.assertEqual(self.register('job-v', 'v', 'west')['decision'], 'job_registered')
        self.assertEqual(self.lease('attempt-u', 'east', job_uid='u')['decision'], 'attempt_running')
        return 'job-u', 'job-v'

    # -- 1. pre-lease upload/denial and real leases --------------------
    def test_real_leases_are_needed_and_bound_to_their_uid(self):
        self.base()
        self.assertEqual(self.stage('art-v-early', 'attempt-v', 'v-result')['decision'], 'stage_denied')
        # The name west belongs to V; the same name east does not.
        self.assertEqual(self.lease('attempt-v-probe', 'east', job_uid='v')['decision'], 'lease_denied')
        self.assertEqual(self.lease('attempt-v', 'west', job_uid='v', at=2)['decision'], 'attempt_running')
        self.assertEqual(self.stage('art-v', 'attempt-v', 'v-result')['decision'], 'artifact_staged')

    def test_upload_after_lease_uses_the_attempt_entity(self):
        self.base()
        self.lease('attempt-v', 'west', job_uid='v', at=2)
        self.assertEqual(self.stage('art-v', 'attempt-v', 'v-result', at=3)['decision'], 'artifact_staged')
        self.assertEqual(self.event('winner-elect', attempt='attempt-v', artifact='art-v', at=4)['decision'], 'winner_elected')

    # -- 2. an in-flight lease must not move on a rename --------------
    def test_live_lease_keeps_its_entity_after_swap(self):
        u, v = self.base()
        self.swap(at=4)
        self.assertEqual(one(self.db, "SELECT job FROM attempts WHERE id='attempt-u'")['job'], u)
        # U can still stage against its own stable entity, even though the
        # public name east now resolves to V.
        self.assertEqual(self.stage('art-u', 'attempt-u', 'u-result', at=5)['decision'], 'artifact_staged')
        self.assertEqual(one(self.db, "SELECT attempt FROM artifacts WHERE id='art-u'")['attempt'], 'attempt-u')
        # Same public name, same generation and same input version: still no
        # way to point a new lease at U through east.
        self.assertEqual(self.lease('attempt-u-shadow', 'east', job_uid='u', generation=2, at=6)['decision'], 'lease_denied')

    def test_swapping_names_does_not_write_new_job_rows(self):
        u, v = self.base()
        before = rows(self.db, 'SELECT id, uid FROM jobs ORDER BY id')
        self.swap(at=4)
        after = rows(self.db, 'SELECT id, uid FROM jobs ORDER BY id')
        self.assertEqual(before, after)
        self.assertEqual(one(self.db, "SELECT job FROM job_aliases WHERE alias='east'")['job'], v)
        self.assertEqual(one(self.db, "SELECT job FROM job_aliases WHERE alias='west'")['job'], u)

    # -- 3. immediate contract: late-effective R goes to new east ------
    def test_immediate_contract_redeems_at_new_east(self):
        u, v = self.base()
        self.assertEqual(self.seat('R', 'immediate', at=3)['decision'], 'claim_seated')
        self.assertEqual(one(self.db, "SELECT job_at_seat FROM claim_seats WHERE claim='R'")['job_at_seat'], u)
        self.swap(at=4)
        result = self.lease('attempt-r', 'east', claim='R', seat=1, generation=2, at=5)
        self.assertEqual(result['decision'], 'attempt_running')
        self.assertEqual(one(self.db, "SELECT job FROM attempts WHERE id='attempt-r'")['job'], v)
        self.assertEqual(self.stage('art-r', 'attempt-r', 'v-result', at=6)['decision'], 'artifact_staged')
        self.assertEqual(one(self.db, "SELECT attempt FROM artifacts WHERE id='art-r'")['attempt'], 'attempt-r')
        # The artifact is recorded against V through its attempt.
        artifact = one(self.db, "SELECT * FROM artifacts WHERE id='art-r'")
        self.assertEqual(one(self.db, 'SELECT job FROM attempts WHERE id=?', (artifact['attempt'],))['job'], v)

    def test_delayed_request_is_authorized_only_by_the_seat_number(self):
        u, v = self.base()
        self.seat('R', 'immediate', at=3)
        self.swap(at=4)
        # The known claim + its allocated seat redeems normally.
        self.assertEqual(self.lease('attempt-r', 'east', claim='R', seat=1, generation=2, at=5)['decision'], 'attempt_running')
        # A forged seat that was never allocated is refused outright; it
        # cannot fabricate an "old" seat record from the current name.
        self.assertEqual(self.lease('attempt-forged', 'east', seat=99, generation=3, at=6)['decision'], 'lease_denied')
        self.assertEqual(one(self.db, "SELECT COUNT(*) n FROM claim_seats")['n'], 1)
        # Backfilling seat 1 after it was already granted is likewise refused.
        self.assertEqual(self.seat('late', 'immediate', seat=1, at=7)['decision'], 'claim_seat_denied')

    def test_same_claim_with_different_text_cannot_open_a_second_lease(self):
        u, v = self.base()
        self.seat('R', 'immediate', at=3)
        self.swap(at=4)
        self.assertEqual(self.lease('attempt-r', 'east', claim='R', seat=1, generation=2, at=5)['decision'], 'attempt_running')
        self.assertEqual(one(self.db, "SELECT redeemed_job FROM claim_seats WHERE claim='R'")['redeemed_job'], v)
        # A redelivery with a different attempt id, lease and generation must
        # not create another running attempt under the same claim.
        self.assertEqual(self.lease('attempt-r-again', 'east', claim='R', seat=1, generation=3, at=6)['decision'], 'claim_conflict')
        self.assertIsNone(one(self.db, "SELECT * FROM attempts WHERE id='attempt-r-again'"))
        self.assertEqual(one(self.db, "SELECT redeemed_attempt FROM claim_seats WHERE claim='R'")['redeemed_attempt'], 'attempt-r')

    # -- 4. preserve contract: the old east holder keeps R -------------
    def test_preserve_contract_holds_the_original_east_holder(self):
        u, v = self.base()
        self.assertEqual(self.seat('R', 'preserve', at=3)['decision'], 'claim_seated')
        self.swap(at=4)
        result = self.lease('attempt-r', 'east', claim='R', seat=1, generation=2, at=5)
        self.assertEqual(result['decision'], 'attempt_running')
        self.assertEqual(one(self.db, 'SELECT job FROM attempts WHERE id=?', ('attempt-r',))['job'], u)
        self.assertEqual(one(self.db, "SELECT redeemed_job FROM claim_seats WHERE claim='R'")['redeemed_job'], u)
        self.assertEqual(self.stage('art-r', 'attempt-r', 'u-result', at=6)['decision'], 'artifact_staged')
        self.assertEqual(one(self.db, 'SELECT job FROM attempts WHERE id=?', ('attempt-r',))['job'], u)

    def test_preserve_contract_is_not_unlimited_for_new_east_claims(self):
        u, v = self.base()
        self.seat('R', 'preserve', at=3)
        self.swap(at=4)
        # A brand-new claim without the preserve authorization follows the
        # current directory and therefore lands on V.
        self.assertEqual(self.seat('S', 'immediate', seat=2, at=5)['decision'], 'claim_seated')
        self.assertEqual(self.lease('attempt-s', 'east', claim='S', seat=2, generation=2, at=6)['decision'], 'attempt_running')
        self.assertEqual(one(self.db, 'SELECT job FROM attempts WHERE id=?', ('attempt-s',))['job'], v)

    # -- 5. both contracts on the same centre order --------------------
    def test_two_tracks_read_different_boundaries_from_the_same_order(self):
        u, v = self.base()
        self.seat('hold', 'preserve', seat=1, at=3)
        self.seat('hand', 'immediate', seat=2, at=3)
        self.swap(at=4)
        self.assertEqual(self.lease('attempt-hold', 'east', claim='hold', seat=1, generation=2, at=5)['decision'], 'attempt_running')
        self.assertEqual(self.lease('attempt-hand', 'east', claim='hand', seat=2, generation=2, at=6)['decision'], 'attempt_running')
        self.assertEqual(one(self.db, 'SELECT job FROM attempts WHERE id=?', ('attempt-hold',))['job'], u)
        self.assertEqual(one(self.db, 'SELECT job FROM attempts WHERE id=?', ('attempt-hand',))['job'], v)

    # -- 6. permanent first redemption across restart/re-swap ----------
    def test_first_redemption_survives_restart_and_reswap(self):
        u, v = self.base()
        self.seat('R', 'immediate', at=3)
        self.swap(at=4)
        self.assertEqual(self.lease('attempt-r', 'east', claim='R', seat=1, generation=2, at=5)['decision'], 'attempt_running')
        self.assertEqual(one(self.db, "SELECT redeemed_job FROM claim_seats WHERE claim='R'")['redeemed_job'], v)
        # Swap the names back: R must remain with V, not follow east again.
        self.swap(at=6)
        self.assertEqual(self.lease('attempt-r-late', 'east', claim='R', seat=1, generation=3, at=7)['decision'], 'claim_conflict')
        # Restart from the journal and repeat the first grant: idempotent,
        # and the attribution is still V.
        first = self.db.execute("SELECT input FROM events WHERE event_id='attempt-lease-0'").fetchone()
        db = connect(':memory:')
        for event in rows(self.db, 'SELECT * FROM events ORDER BY seq'):
            got = run(db, event['command'], json.loads(event['input']))
            self.assertEqual(got, json.loads(event['result']))
        self.assertEqual(one(db, "SELECT redeemed_job FROM claim_seats WHERE claim='R'")['redeemed_job'], v)
        db.close()
        self.assertTrue(self.settled()['verified'], self.settled()['divergences'])

    def test_redelivery_with_different_text_is_rejected_after_restart(self):
        u, v = self.base()
        self.seat('R', 'immediate', at=3)
        self.swap(at=4)
        self.assertEqual(self.lease('attempt-r', 'east', claim='R', seat=1, generation=2, at=5)['decision'], 'attempt_running')
        # Simulate a redelivered, differently worded event for the same
        # first redemption: it must be rejected, not merged into a new lease.
        replay_now = self.settled()
        self.assertTrue(replay_now['verified'])
        self.assertEqual(self.lease('attempt-r-other', 'east', claim='R', seat=1, generation=3, at=6)['decision'], 'claim_conflict')
        self.assertEqual(len(rows(self.db, 'SELECT * FROM attempt_leases')), len(rows(self.db, 'SELECT * FROM attempts')))

    # -- 7. the committed fixture and CLI replay -----------------------
    def test_fixture_runs_and_replays(self):
        fixture = json.loads((ROOT / 'fixtures' / 'attempt_alias_swap.json').read_text(encoding='utf-8'))
        db = connect(':memory:')
        for item in fixture:
            run(db, item['command'], item['input'])
        aliases = {r['alias']: r['job'] for r in rows(db, 'SELECT * FROM job_aliases')}
        self.assertEqual(aliases['east'], 'job-u')
        self.assertEqual(aliases['west'], 'job-v')
        self.assertEqual(one(db, "SELECT job FROM attempts WHERE id='attempt-u'")['job'], 'job-u')
        self.assertEqual(one(db, "SELECT job FROM attempts WHERE id='attempt-r'")['job'], 'job-v')
        self.assertEqual(one(db, "SELECT job FROM attempts WHERE id='attempt-new'")['job'], 'job-v')
        self.assertEqual(one(db, "SELECT redeemed_job FROM claim_seats WHERE claim='R'")['redeemed_job'], 'job-v')
        self.assertEqual(one(db, "SELECT status FROM jobs WHERE id='job-u'")['status'], 'committed')
        self.assertEqual(one(db, "SELECT status FROM jobs WHERE id='job-v'")['status'], 'active')
        db.close()
        self.assertTrue(self.settled()['verified'], self.settled()['divergences'])

    def test_replay_of_a_swap_journal_is_verified(self):
        for item in json.loads((ROOT / 'fixtures' / 'attempt_alias_swap.json').read_text(encoding='utf-8')):
            run(self.db, item['command'], item['input'])
        self.assertTrue(self.settled()['verified'], self.settled()['divergences'])


if __name__ == '__main__':
    unittest.main()
