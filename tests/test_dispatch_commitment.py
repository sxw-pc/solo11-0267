"""Commitments that must be honored before the maintenance state is revealed."""
import tempfile
import unittest
from pathlib import Path

from jobclaim.store import connect, one, replay, rows, run


class CommitmentTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / 'state.sqlite'
        self.db = connect(self.path)
        self.n = 0

    def tearDown(self):
        self.db.close()
        self.tmp.cleanup()

    def do(self, command, module, **payload):
        self.n += 1
        payload.setdefault('id', f'event-{self.n}')
        payload.setdefault('event_id', f'event-{self.n}')
        return run(self.db, module, payload)

    # -- scenario building blocks ---------------------------------------
    def register(self, job, uid, max_parallel=2):
        return self.do('attempt', 'attempt', op='job-register', id=job, uid=uid,
                       idx=0, input_version=1, max_parallel=max_parallel)

    def lane(self, lane, capacity):
        return self.do('dispatch', 'dispatch', op='lane', id=lane, capacity=capacity)

    def lease(self, attempt, at, expires, generation):
        return self.do('attempt', 'attempt', op='attempt-lease', id=attempt,
                       lease=f'lease-{attempt}', job='job-r', job_uid='uid-r',
                       uid=f'runner-{attempt}', generation=generation,
                       at=at, expires=expires)

    def book(self, identity, lane, low, high, seats=1, job='job-r'):
        return self.do('dispatch', 'dispatch', op='book', id=identity, lane=lane,
                       job=job, earliest=low, latest=high, seats=seats)

    def activate(self, booking, attempt, at):
        return self.do('dispatch', 'dispatch', op='activate', id=booking,
                       attempt=attempt, at=at)

    def plan(self, contract, state, step, lane, low, high):
        return self.do('dispatch', 'dispatch', op='plan', contract=contract,
                       state=state, step=step, lane=lane, earliest=low, latest=high)

    def contract(self, identity, mode, low, high, lane=None):
        return self.do('dispatch', 'dispatch', op='contract', id=identity,
                       job='job-r', mode=mode, earliest=low, latest=high,
                       **({'lane': lane} if lane else {}))

    def commit(self, contract, cancelled=False, **extra):
        return self.do('dispatch', 'dispatch', op='commit', contract=contract,
                       **({'cancelled': True} if cancelled else {}), **extra)

    def settle(self, contract, lane=None, state=None):
        return self.do('dispatch', 'dispatch', op='settle', contract=contract,
                       job='job-r', **({'lane': lane} if lane else {}),
                       **({'state': state} if state else {}))

    def shared_plans(self, contract, prepare_lane='N', successors=('E', 'W')):
        """The regular schedule: prepare on N, then finish on the live lane."""
        self.plan(contract, 'good', 'prepare', prepare_lane, 2, 3)
        self.plan(contract, 'bad', 'prepare', prepare_lane, 2, 3)
        self.plan(contract, 'good', 'execute', successors[0], 3, 4)
        self.plan(contract, 'bad', 'execute', successors[1], 3, 4)

    def ticket_plans(self, contract):
        """Counter-case: prepare consumes E's or W's one-shot cache ticket."""
        self.plan(contract, 'good', 'prepare', 'E', 2, 3)
        self.plan(contract, 'good', 'execute', 'E', 3, 4)
        self.plan(contract, 'bad', 'prepare', 'W', 2, 3)
        self.plan(contract, 'bad', 'execute', 'W', 3, 4)

    def probe(self, identity, lane, low, high):
        return self.do('dispatch', 'dispatch', op='probe', id=identity,
                       job='job-r', lane=lane, earliest=low, latest=high)

    def bookings(self, lane=None, job='job-r'):
        sql = 'SELECT * FROM dispatch_bookings WHERE job=?'
        args = [job]
        if lane:
            sql += ' AND lane=?'
            args.append(lane)
        return rows(self.db, sql, tuple(args))

    # -- the [2,6) reservation through the existing entry points ---------
    def test_activation_needs_a_real_running_attempt_inside_the_window(self):
        self.register('job-r', 'uid-r')
        self.lane('N', 2)
        self.assertEqual(self.book('slot', 'N', 2, 6)['decision'], 'lane_booked')
        # No attempt A yet: the reservation alone cannot be activated.
        self.assertEqual(self.activate('slot', 'attempt-a', 2)['decision'],
                         'booking_activation_denied')
        self.assertEqual(self.lease('attempt-a', 2, 6, 1)['decision'], 'attempt_running')
        self.assertEqual(self.activate('slot', 'attempt-a', 2)['decision'],
                         'booking_activated')
        self.assertEqual(one(self.db, "SELECT activated FROM dispatch_bookings WHERE id='slot'")['activated'],
                         'attempt-a')
        # A real attempt outside the booking window is refused.
        self.assertEqual(self.book('other', 'N', 2, 6)['decision'], 'lane_booked')
        self.assertEqual(self.lease('attempt-early', 1, 6, 2)['decision'], 'attempt_running')
        self.assertEqual(self.activate('other', 'attempt-early', 2)['decision'],
                         'booking_activation_denied')

    def test_variable_contract_signs_one_real_shared_seat(self):
        self.register('job-r', 'uid-r')
        for lane, capacity in (('N', 2), ('E', 1), ('W', 1)):
            self.lane(lane, capacity)
        self.contract('c-var', 'variable', 2, 6)
        self.shared_plans('c-var')

        decision = self.commit('c-var')
        self.assertEqual(decision['decision'], 'commitment_signed')
        self.assertEqual(decision['mode'], 'variable')
        self.assertEqual(decision['lane'], 'N')
        # The promise lands a real booking, not a display-only plan.
        signed = one(self.db, 'SELECT * FROM dispatch_bookings WHERE id=?',
                     (decision['booking'],))
        self.assertEqual((signed['lane'], signed['earliest'], signed['latest'], signed['seats']),
                         ('N', 2, 6, 1))
        # The later leg stays conditional: neither discriminating lane is taken.
        self.assertEqual(self.bookings('E'), [])
        self.assertEqual(self.bookings('W'), [])

    def test_signed_seat_is_activated_only_by_a_real_attempt(self):
        self.register('job-r', 'uid-r')
        for lane, capacity in (('N', 2), ('E', 1), ('W', 1)):
            self.lane(lane, capacity)
        self.contract('c-var', 'variable', 2, 6)
        self.shared_plans('c-var')
        signed = self.commit('c-var')
        self.assertIsNone(one(self.db, 'SELECT activated FROM dispatch_bookings WHERE id=?',
                              (signed['booking'],))['activated'])
        self.assertEqual(self.lease('attempt-a', 2, 6, 1)['decision'], 'attempt_running')
        self.assertEqual(self.activate(signed['booking'], 'attempt-a', 2)['decision'],
                         'booking_activated')
        self.assertEqual(one(self.db, 'SELECT activated FROM dispatch_bookings WHERE id=?',
                             (signed['booking'],))['activated'], 'attempt-a')

    def test_revealed_lane_confirms_the_conditional_successor(self):
        self.register('job-r', 'uid-r')
        for lane, capacity in (('N', 2), ('E', 1), ('W', 1)):
            self.lane(lane, capacity)
        self.contract('c-var', 'variable', 2, 6)
        self.shared_plans('c-var')
        signed = self.commit('c-var')
        # Good state: lane E becomes usable after the signal at 3.
        outcome = self.settle('c-var', lane='E')
        self.assertEqual(outcome['decision'], 'work_confirmed')
        self.assertEqual(outcome['lane'], 'E')
        successor = one(self.db, 'SELECT * FROM dispatch_bookings WHERE id=?',
                        (outcome['booking'],))
        self.assertEqual((successor['lane'], successor['earliest'], successor['latest']),
                         ('E', 3, 4))
        # The shared first-step seat remains a real accepted reservation.
        self.assertIsNotNone(one(self.db, 'SELECT * FROM dispatch_bookings WHERE id=?',
                                 (signed['booking'],)))
        self.assertTrue(replay(self.path)['verified'])

    # -- counter-case: mutually exclusive first step -----------------------
    def test_mutually_exclusive_first_step_only_defers(self):
        self.register('job-r', 'uid-r')
        for lane, capacity in (('N', 2), ('E', 1), ('W', 1)):
            self.lane(lane, capacity)
        self.contract('c-bad', 'variable', 2, 6)
        self.ticket_plans('c-bad')
        # Each state is individually feasible before the reveal.
        self.assertTrue(self.bookings('E') == [] and self.bookings('W') == [])

        decision = self.commit('c-bad')
        self.assertEqual(decision['decision'], 'deferred')
        self.assertEqual(decision['reason'], 'mutually_exclusive_first_step')
        # Nothing is promised, so no booking and no commitment row appears.
        self.assertEqual(one(self.db, 'SELECT COUNT(*) n FROM dispatch_bookings')['n'], 0)
        self.assertIsNone(one(self.db, 'SELECT * FROM lane_commitments'))
        # Revealing a state later cannot conjure a commitment either.
        later = self.settle('c-bad', lane='E')
        self.assertEqual(later['decision'], 'deferred')
        self.assertEqual(later['reason'], 'no_commitment')

    # -- the fixed recording contract -------------------------------------
    def test_fixed_contract_defers_until_cancellation_is_proven(self):
        self.register('job-r', 'uid-r')
        for lane, capacity in (('N', 2), ('E', 1), ('W', 1), ('Q', 1)):
            self.lane(lane, capacity)
        running = self.probe('probe-q', 'Q', 0, 1)
        self.assertEqual(running['decision'], 'probe_registered')
        probe_row = lambda: one(self.db, 'SELECT * FROM dispatch_bookings WHERE id=?',
                                (running['booking'],))
        before = probe_row()

        self.contract('c-fixed', 'fixed', 2, 6, lane='E')
        self.shared_plans('c-fixed')
        decision = self.commit('c-fixed')
        self.assertEqual(decision['decision'], 'deferred')
        self.assertEqual(decision['reason'], 'pinned_lane_not_universal')
        self.assertEqual(one(self.db, 'SELECT COUNT(*) n FROM lane_commitments')['n'], 0)
        # The accepted probe keeps its own seat untouched.
        self.assertEqual(probe_row(), before)
        self.assertIsNone(probe_row()['released'])

        # Once maintenance is proven cancelled before the first step, a
        # specific fixed seat may be signed.
        signed = self.commit('c-fixed', cancelled=True)
        self.assertEqual(signed['decision'], 'commitment_signed')
        self.assertEqual(signed['mode'], 'fixed')
        self.assertEqual(signed['lane'], 'E')
        reserved = one(self.db, 'SELECT * FROM dispatch_bookings WHERE id=?',
                       (signed['booking'],))
        self.assertEqual((reserved['lane'], reserved['earliest'], reserved['latest']),
                         ('E', 2, 6))
        # The probe still runs normally and frees its seat at its own end.
        self.assertEqual(self.do('dispatch', 'dispatch', op='release',
                                 id=running['booking'], at=1)['decision'],
                         'booking_released')

    def test_fixed_lane_mismatch_defers_and_keeps_the_accepted_booking(self):
        self.register('job-r', 'uid-r')
        for lane, capacity in (('N', 2), ('E', 1), ('W', 1)):
            self.lane(lane, capacity)
        self.contract('c-fixed', 'fixed', 2, 6, lane='E')
        self.shared_plans('c-fixed')
        signed = self.commit('c-fixed', cancelled=True)
        self.assertEqual(signed['decision'], 'commitment_signed')
        # The revealed state only offers W: the pinned contract would have to
        # change lane, so it defers instead of switching.
        outcome = self.settle('c-fixed', lane='W')
        self.assertEqual(outcome['decision'], 'deferred')
        self.assertEqual(outcome['reason'], 'pinned_lane_changed')
        # The formally accepted reservation is still on the books.
        self.assertIsNotNone(one(self.db, 'SELECT * FROM dispatch_bookings WHERE id=?',
                                 (signed['booking'],)))
        self.assertEqual(one(self.db, 'SELECT status FROM lane_commitments')['status'],
                         'reserved')

    # -- differing reservations for the two contract kinds -----------------
    def test_fixed_and_variable_contracts_land_different_reservations(self):
        self.register('job-r', 'uid-r')
        for lane, capacity in (('N', 2), ('E', 1), ('W', 1)):
            self.lane(lane, capacity)
        self.contract('c-var', 'variable', 2, 6)
        self.shared_plans('c-var')
        variable = self.commit('c-var')
        self.assertEqual(variable['lane'], 'N')

        # Both states now stay on the pinned port, so a fixed contract can be
        # signed early on that port alone.
        self.contract('c-fix', 'fixed', 2, 6, lane='E')
        self.plan('c-fix', 'good', 'prepare', 'E', 2, 3)
        self.plan('c-fix', 'good', 'execute', 'E', 3, 4)
        self.plan('c-fix', 'bad', 'prepare', 'E', 2, 3)
        self.plan('c-fix', 'bad', 'execute', 'E', 4, 5)
        fixed = self.commit('c-fix')
        self.assertEqual(fixed['decision'], 'commitment_signed')
        self.assertEqual(fixed['lane'], 'E')

        self.assertNotEqual(variable['booking'], fixed['booking'])
        self.assertEqual(one(self.db, 'SELECT lane FROM dispatch_bookings WHERE id=?',
                             (variable['booking'],))['lane'], 'N')
        self.assertEqual(one(self.db, 'SELECT lane FROM dispatch_bookings WHERE id=?',
                             (fixed['booking'],))['lane'], 'E')

    def test_fixture_is_replayable(self):
        import json
        fixture = Path('fixtures/dispatch_commitment.json').read_text(encoding='utf-8')
        results = [run(self.db, item['command'], item['input']) for item in json.loads(fixture)]
        self.assertEqual([r['decision'] for r in results if r['decision'] in
                          ('commitment_signed', 'work_confirmed', 'booking_activated')],
                         ['commitment_signed', 'booking_activated',
                          'work_confirmed', 'booking_activated'])
        self.assertTrue(replay(self.path)['verified'])

    def test_deferred_contract_never_lands_a_booking(self):
        self.register('job-r', 'uid-r')
        for lane, capacity in (('N', 2), ('E', 1), ('W', 1)):
            self.lane(lane, capacity)
        self.contract('c-bad', 'variable', 2, 6)
        self.ticket_plans('c-bad')
        self.assertEqual(self.commit('c-bad')['decision'], 'deferred')
        # The optimization may not silently convert a deferred offer into a
        # display-only booking; the ledger holds no seat for this contract.
        self.assertEqual(self.bookings(), [])
        self.assertEqual(one(self.db, 'SELECT COUNT(*) n FROM lane_commitments')['n'], 0)
        # An already accepted booking for other work is left untouched by a
        # deferred commitment.
        self.assertEqual(self.book('other', 'N', 2, 4)['decision'], 'lane_booked')
        before = one(self.db, "SELECT * FROM dispatch_bookings WHERE id='other'")
        self.assertEqual(self.commit('c-bad')['decision'], 'deferred')
        self.assertEqual(one(self.db, "SELECT * FROM dispatch_bookings WHERE id='other'"), before)


if __name__ == '__main__':
    unittest.main()
