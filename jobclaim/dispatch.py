"""Local capacity reservations for registered jobs and running attempts."""
from .store import one

SCHEMA = """
CREATE TABLE IF NOT EXISTS runner_lanes(id TEXT PRIMARY KEY, capacity INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS dispatch_bookings(
    id TEXT PRIMARY KEY, lane TEXT NOT NULL, job TEXT NOT NULL,
    earliest INTEGER NOT NULL, latest INTEGER NOT NULL, seats INTEGER NOT NULL,
    activated TEXT UNIQUE, released INTEGER
);
"""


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
        lane = one(db, 'SELECT * FROM runner_lanes WHERE id=?', (command['lane'],))
        job = one(db, 'SELECT * FROM jobs WHERE id=?', (command['job'],))
        if not lane or not job or job['status'] == 'committed' or any(type(n) is not int for n in (low, high, seats)) or not (low < high and 1 <= seats <= lane['capacity']):
            return {'decision': 'booking_denied'}
        if one(db, 'SELECT id FROM dispatch_bookings WHERE id=?', (identity,)):
            return {'decision': 'booking_denied'}
        # Every interval contributes its change in occupancy at its endpoints.
        changes = {low: seats, high: -seats}
        for row in db.execute('SELECT earliest, latest, seats FROM dispatch_bookings WHERE lane=? AND released IS NULL AND earliest<? AND latest>?', (lane['id'], high, low)):
            start, end = max(low, row['earliest']), min(high, row['latest'])
            changes[start] = changes.get(start, 0) + row['seats']
            changes[end] = changes.get(end, 0) - row['seats']
        load = 0
        for time in sorted(changes):
            load += changes[time]
            if load > lane['capacity']:
                return {'decision': 'lane_saturated', 'at': time}
        db.execute('INSERT INTO dispatch_bookings VALUES(?,?,?,?,?,?,NULL,NULL)', (identity, lane['id'], job['id'], low, high, seats))
        return {'decision': 'lane_booked'}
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
    return {'decision': 'unknown_operation'}
