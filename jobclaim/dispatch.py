"""Local capacity reservations for registered jobs and running attempts.

The plain layer is unchanged: ``book`` reserves seats on a lane over a
half-open interval, ``activate`` binds a booking to a compatible running
attempt (using the attempt's ``started``/``expires`` from ``attempt.py``),
and ``release`` gives the seat back.

On top of it this module models *promising a run before the maintenance state
is known*:

``probe``
    A real occupancy (the published probe Q).  It books a seat immediately and
    is never touched by commitment planning, so it cannot be preempted.

``plan``
    Records one step of one state's optimal plan.  Several plans may share a
    contract; the state label (``good``/``bad``) keeps them apart.

``contract``
    Registers a ``fixed`` contract (pinned to one port, forbidden to switch
    lane) or a ``variable`` contract (allowed to use whatever lane the revealed
    state offers).

``commit``
    Signs the contract with a *real* booking before the state is revealed, but
    only when the first step provably completes in every still-legal
    continuation:

    * ``variable``: the later step may need lane E or W, yet exactly one
      prepare lane exists and it is neither.  The shared prepare seat is
      booked; the successor stays conditional.  Borrowing one lane for one
      state and a different lane for the other is refused
      (``mutually_exclusive_first_step``), because the merged result would
      break on one trajectory.
    * ``fixed``: the pinned port must be the only lane the surviving plans
      use.  A maintenance-cancellation proof obtained before the first step
      lifts that requirement.

    A deferred contract lands no booking; the caller must not promise it.

``settle``
    The maintenance signal reveals which lane is usable.  The conditional
    successor is booked on that lane (or, for a pinned contract, confirmed only
    on the pinned lane).  A mismatch defers instead of switching lanes.

An accepted reservation is never lent to a workload its contract forbids, and
a step whose attempt really started is never rewritten as never started.
"""
from .store import one, rows

SCHEMA = """
CREATE TABLE IF NOT EXISTS runner_lanes(id TEXT PRIMARY KEY, capacity INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS dispatch_bookings(
    id TEXT PRIMARY KEY, lane TEXT NOT NULL, job TEXT NOT NULL,
    earliest INTEGER NOT NULL, latest INTEGER NOT NULL, seats INTEGER NOT NULL,
    activated TEXT UNIQUE, released INTEGER
);
CREATE TABLE IF NOT EXISTS lane_contracts(
    id TEXT PRIMARY KEY, job TEXT NOT NULL, mode TEXT NOT NULL, lane TEXT,
    earliest INTEGER NOT NULL, latest INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS lane_plans(
    id TEXT PRIMARY KEY, contract TEXT NOT NULL, state TEXT NOT NULL,
    step TEXT NOT NULL, lane TEXT NOT NULL,
    earliest INTEGER NOT NULL, latest INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS lane_probes(
    id TEXT PRIMARY KEY, job TEXT NOT NULL, lane TEXT NOT NULL,
    earliest INTEGER NOT NULL, latest INTEGER NOT NULL, booking TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS lane_commitments(
    id TEXT PRIMARY KEY, contract TEXT NOT NULL, job TEXT NOT NULL, mode TEXT NOT NULL,
    booking TEXT NOT NULL, successor TEXT, status TEXT NOT NULL
);
"""

MODES = {'fixed', 'variable'}
STEPS = {'prepare', 'execute'}


def _times(*values):
    return all(type(v) is int for v in values)


def _occupancy(db, lane, low, high, extra=()):
    """Signed load changes for live bookings on ``lane`` over ``low..high``.

    ``extra`` adds hypothetical seat placements, so a proposed reservation is
    weighed on the same load curve it would join.
    """
    changes = {}
    for row in db.execute(
            "SELECT earliest,latest,seats FROM dispatch_bookings "
            "WHERE lane=? AND released IS NULL AND earliest<? AND latest>?",
            (lane, high, low)):
        start, end = max(low, row['earliest']), min(high, row['latest'])
        changes[start] = changes.get(start, 0) + row['seats']
        changes[end] = changes.get(end, 0) - row['seats']
    for start0, end0 in extra:
        start, end = max(low, start0), min(high, end0)
        changes[start] = changes.get(start, 0) + 1
        changes[end] = changes.get(end, 0) - 1
    return changes


def _fits(db, lane_id, low, high, extra=()):
    """May one more seat be placed on ``lane_id`` over the whole span?"""
    lane = one(db, 'SELECT * FROM runner_lanes WHERE id=?', (lane_id,))
    if not lane:
        return False
    load = 0
    changes = _occupancy(db, lane['id'], low, high, extra)
    for time in sorted(changes):
        load += changes[time]
        if load > lane['capacity']:
            return False
    return True


def _free_span(db, lane_id, low, high):
    """A lane has room for one more seat across the whole interval."""
    return _fits(db, lane_id, low, high, ((low, high),))


def _place_booking(db, identity, lane, job, low, high, seats):
    """The one real booking path; ``book`` and every commitment go through it."""
    lane_row = one(db, 'SELECT * FROM runner_lanes WHERE id=?', (lane,))
    job_row = one(db, 'SELECT * FROM jobs WHERE id=?', (job,))
    if (not lane_row or not job_row or job_row['status'] == 'committed' or
            not _times(low, high, seats) or not (low < high and 1 <= seats <= lane_row['capacity'])):
        return {'decision': 'booking_denied'}
    if one(db, 'SELECT id FROM dispatch_bookings WHERE id=?', (identity,)):
        return {'decision': 'booking_denied'}
    load = 0
    changes = _occupancy(db, lane_row['id'], low, high)
    changes[low] = changes.get(low, 0) + seats
    changes[high] = changes.get(high, 0) - seats
    for time in sorted(changes):
        load += changes[time]
        if load > lane_row['capacity']:
            return {'decision': 'lane_saturated', 'at': time}
    db.execute('INSERT INTO dispatch_bookings VALUES(?,?,?,?,?,?,NULL,NULL)',
               (identity, lane_row['id'], job_row['id'], low, high, seats))
    return {'decision': 'lane_booked'}


def _plans(db, contract):
    return rows(db, 'SELECT * FROM lane_plans WHERE contract=? ORDER BY state,step,id',
                (contract,))


def _plan_lanes(db, contract):
    return sorted({r['lane'] for r in _plans(db, contract)})


def _step_lanes(db, contract, step):
    return sorted({r['lane'] for r in _plans(db, contract) if r['step'] == step})


def _states(db, contract):
    return sorted({r['state'] for r in _plans(db, contract)})


def _state_rows(db, contract, state, step):
    return [r for r in _plans(db, contract) if r['state'] == state and r['step'] == step]


def _deferred(reason, extra=None):
    result = {'decision': 'deferred', 'reason': reason}
    if extra:
        result.update(extra)
    return result


def _denied(reason='contract_denied'):
    return {'decision': reason}


def handle(db, command):
    operation, identity = command['op'], command['id']
    if operation == 'lane':
        capacity = command['capacity']
        if type(capacity) is not int or capacity < 1 or one(db, 'SELECT id FROM runner_lanes WHERE id=?', (identity,)):
            return {'decision': 'lane_denied'}
        db.execute('INSERT INTO runner_lanes VALUES(?,?)', (identity, capacity))
        return {'decision': 'lane_opened'}
    if operation == 'book':
        low, high, seats = (command[k] for k in ('earliest', 'latest', 'seats'))
        return _place_booking(db, identity, command['lane'], command['job'], low, high, seats)
    if operation == 'activate':
        at = command['at']
        booking = one(db, 'SELECT * FROM dispatch_bookings WHERE id=?', (identity,))
        attempt = one(db, 'SELECT * FROM attempts WHERE id=?', (command['attempt'],))
        if not booking or not attempt or booking['job'] != attempt['job'] or booking['released'] is not None or booking['activated'] is not None:
            return {'decision': 'booking_activation_denied'}
        if attempt['status'] != 'running' or not booking['earliest'] <= attempt['started'] <= at < attempt['expires'] <= booking['latest']:
            return {'decision': 'booking_activation_denied'}
        if one(db, 'SELECT id FROM dispatch_bookings WHERE activated=?', (attempt['id'],)):
            return {'decision': 'attempt_already_dispatched'}
        db.execute('UPDATE dispatch_bookings SET activated=? WHERE id=?', (attempt['id'], identity))
        return {'decision': 'booking_activated', 'attempt': attempt['id']}
    if operation == 'release':
        at = command['at']
        booking = one(db, 'SELECT * FROM dispatch_bookings WHERE id=?', (identity,))
        if not booking or booking['released'] is not None:
            return {'decision': 'booking_release_denied'}
        if booking['activated']:
            attempt = one(db, 'SELECT * FROM attempts WHERE id=?', (booking['activated'],))
            if attempt['status'] == 'running' and at < attempt['expires']:
                return {'decision': 'booking_in_use'}
        db.execute('UPDATE dispatch_bookings SET released=? WHERE id=?', (at, identity))
        return {'decision': 'booking_released'}

    if operation == 'probe':
        # The probe is a real occupancy.  It books at once and cannot be
        # preempted or borrowed by any later commitment.
        low, high = command['earliest'], command['latest']
        job = one(db, 'SELECT * FROM jobs WHERE id=?', (command['job'],))
        if (not job or not _times(low, high) or not low < high or
                one(db, 'SELECT id FROM lane_probes WHERE id=?', (identity,))):
            return _denied('probe_denied')
        booking = _place_booking(db, 'probe:' + identity, command['lane'], job['id'], low, high, 1)
        if booking['decision'] != 'lane_booked':
            return _denied('probe_denied')
        db.execute('INSERT INTO lane_probes VALUES(?,?,?,?,?,?)',
                   (identity, job['id'], command['lane'], low, high, 'probe:' + identity))
        return {'decision': 'probe_registered', 'booking': 'probe:' + identity,
                'lane': command['lane']}

    if operation == 'plan':
        contract, state = command['contract'], command.get('state', '')
        lane = one(db, 'SELECT * FROM runner_lanes WHERE id=?', (command['lane'],))
        low, high = command['earliest'], command['latest']
        if (not contract or not state or command['step'] not in STEPS or not lane or
                not _times(low, high) or not low < high or
                one(db, 'SELECT id FROM lane_plans WHERE id=?', (identity,))):
            return _denied('plan_denied')
        db.execute('INSERT INTO lane_plans VALUES(?,?,?,?,?,?,?)',
                   (identity, contract, state, command['step'], lane['id'], low, high))
        return {'decision': 'plan_recorded', 'contract': contract, 'state': state,
                'step': command['step'], 'lane': lane['id']}

    if operation == 'contract':
        mode, job = command['mode'], one(db, 'SELECT * FROM jobs WHERE id=?', (command['job'],))
        low, high = command['earliest'], command['latest']
        lane = command.get('lane')
        if (mode not in MODES or not job or not _times(low, high) or not low < high or
                (mode == 'fixed' and not one(db, 'SELECT id FROM runner_lanes WHERE id=?', (lane,))) or
                one(db, 'SELECT id FROM lane_contracts WHERE id=?', (identity,))):
            return _denied('contract_denied')
        db.execute('INSERT INTO lane_contracts VALUES(?,?,?,?,?,?)',
                   (identity, job['id'], mode, lane, low, high))
        return {'decision': 'contract_registered', 'mode': mode,
                **({'lane': lane} if lane else {})}

    if operation == 'commit':
        contract = one(db, 'SELECT * FROM lane_contracts WHERE id=?', (command['contract'],))
        job = one(db, 'SELECT * FROM jobs WHERE id=?', (contract['job'],)) if contract else None
        if (not contract or not job or job['status'] == 'committed' or
                one(db, 'SELECT id FROM lane_commitments WHERE id=?', (identity,))):
            return _denied()
        low, high = contract['earliest'], contract['latest']
        plans = _plans(db, contract['id'])
        if not plans or any(not _state_rows(db, contract['id'], s, 'prepare') or
                            not _state_rows(db, contract['id'], s, 'execute')
                            for s in _states(db, contract['id'])):
            return _deferred('incomplete_plan')

        if contract['mode'] == 'fixed':
            # A pinned port may be promised early only when every surviving
            # state's plan stays on that port.  A cancellation proof taken
            # before the first step lifts the restriction.
            pinned = contract['lane']
            if not command.get('cancelled'):
                legal = _plan_lanes(db, contract['id'])
                if legal != [pinned] or _step_lanes(db, contract['id'], 'prepare') != [pinned]:
                    return _deferred('pinned_lane_not_universal',
                                     {'pinned': pinned, 'legal': legal})
            if not _free_span(db, pinned, low, high):
                return _deferred('pinned_lane_busy', {'pinned': pinned})
            booking = _place_booking(db, 'commit:' + identity, pinned, job['id'], low, high, 1)
            if booking['decision'] != 'lane_booked':
                return booking
            db.execute('INSERT INTO lane_commitments VALUES(?,?,?,?,?,?,?)',
                       (identity, contract['id'], job['id'], 'fixed',
                        'commit:' + identity, None, 'reserved'))
            return {'decision': 'commitment_signed', 'mode': 'fixed', 'lane': pinned,
                    'booking': 'commit:' + identity}

        # Variable contract.  The shared first step must fit every surviving
        # state: one prepare lane, none of the lanes the later step may need.
        states = _states(db, contract['id'])
        successors = _step_lanes(db, contract['id'], 'execute')
        prepares = _step_lanes(db, contract['id'], 'prepare')
        if len(states) < 2:
            return _deferred('insufficient_state_space', {'states': states})
        if len(successors) < 2:
            return _deferred('single_legal_state', {'legal': successors})
        if len(prepares) != 1:
            return _deferred('mutually_exclusive_first_step', {'legal': prepares})
        prepare = prepares[0]
        if prepare in successors:
            return _deferred('first_step_chooses_state', {'prepare': prepare})
        prepare_rows = [r for r in _plans(db, contract['id']) if r['step'] == 'prepare']
        if len({(r['lane'], r['earliest'], r['latest']) for r in prepare_rows}) != 1:
            return _deferred('first_step_not_shared')
        prepare_span = (prepare_rows[0]['earliest'], prepare_rows[0]['latest'])
        if not _free_span(db, prepare, *prepare_span):
            return _deferred('first_step_lane_busy', {'lane': prepare})
        for lane in successors:
            for row in (r for r in _plans(db, contract['id'])
                        if r['step'] == 'execute' and r['lane'] == lane):
                if not _free_span(db, lane, row['earliest'], row['latest']):
                    return _deferred('successor_lane_busy', {'lane': lane})
        # The shared seat is reserved over the contract window so the accepted
        # promise survives while the successor stays conditional.
        booking = _place_booking(db, 'commit:' + identity, prepare, job['id'], low, high, 1)
        if booking['decision'] != 'lane_booked':
            return booking
        db.execute('INSERT INTO lane_commitments VALUES(?,?,?,?,?,?,?)',
                   (identity, contract['id'], job['id'], 'variable',
                    'commit:' + identity, None, 'reserved'))
        return {'decision': 'commitment_signed', 'mode': 'variable', 'lane': prepare,
                'booking': 'commit:' + identity, 'prepare_span': list(prepare_span),
                'conditional': successors}

    if operation == 'settle':
        # The maintenance state is known.  Confirm the planned successor, or
        # defer: never switch a pinned lane and never re-plan a started step.
        contract = one(db, 'SELECT * FROM lane_contracts WHERE id=?', (command['contract'],))
        commitment = one(db, "SELECT * FROM lane_commitments WHERE contract=? AND status='reserved'",
                         (command['contract'],))
        if not contract or not commitment:
            return _deferred('no_commitment', {'contract': command['contract']})
        if contract['mode'] == 'fixed':
            if command.get('lane') not in (None, contract['lane']):
                return _deferred('pinned_lane_changed',
                                 {'pinned': contract['lane'], 'revealed': command.get('lane')})
            if not _free_span(db, contract['lane'], contract['earliest'], contract['latest']):
                return _deferred('pinned_lane_busy', {'pinned': contract['lane']})
            db.execute("UPDATE lane_commitments SET status='confirmed' WHERE id=?",
                       (commitment['id'],))
            return {'decision': 'work_confirmed', 'mode': 'fixed',
                    'lane': contract['lane'], 'booking': commitment['booking']}

        revealed = command.get('lane')
        if revealed is None and command.get('state'):
            planned = _state_rows(db, contract['id'], command['state'], 'execute')
            revealed = planned[0]['lane'] if planned else None
        if revealed is None:
            return _deferred('state_unresolved')
        planned = [r for r in _plans(db, contract['id'])
                   if r['step'] == 'execute' and r['lane'] == revealed]
        if not planned:
            return _deferred('successor_lane_unplanned', {'lane': revealed})
        span = (min(r['earliest'] for r in planned), max(r['latest'] for r in planned))
        if not _free_span(db, revealed, *span):
            return _deferred('successor_lane_busy', {'lane': revealed})
        successor = _place_booking(db, 'successor:' + command['id'], revealed,
                                   contract['job'], span[0], span[1], 1)
        if successor['decision'] != 'lane_booked':
            return _deferred('successor_lane_busy', {'lane': revealed})
        db.execute("UPDATE lane_commitments SET successor=?, status='confirmed' WHERE id=?",
                   ('successor:' + command['id'], commitment['id']))
        return {'decision': 'work_confirmed', 'mode': 'variable', 'lane': revealed,
                'booking': 'successor:' + command['id'], 'shared': commitment['booking']}

    return {'decision': 'unknown_operation'}
