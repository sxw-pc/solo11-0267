"""Job attempts, redeemable alias swaps and claim-seat authorization.

A row in ``jobs`` is the stable entity.  ``job_aliases`` is the public short
name directory: ``job-swap`` moves both names in one transaction, but no job
row moves and no lease or artifact is re-pointed.

A named claim intent is seated once at the centre.  Its contract fixes the
authorization boundary for a still-unredeemed claim:

* ``immediate`` -- the claim takes the entity that the public alias resolves
  to at redemption time.  A swap committed after the seat was taken therefore
  moves this claim to the new holder of the name.
* ``preserve``  -- the claim keeps the entity the alias resolved to when the
  seat was taken, until the claim is first redeemed.

The first redemption is written permanently.  A later rename, a redelivery
with different text, or a restart cannot move that attempt to another entity.
A lease already issued stays attached to the stable entity captured in
``attempts.job``; identity, generation, public name and input version cannot
transfer it.
"""
from .store import one

SCHEMA = '''
CREATE TABLE IF NOT EXISTS jobs(id TEXT PRIMARY KEY,uid TEXT,idx INTEGER,input_version INTEGER,max_parallel INTEGER,status TEXT);
CREATE TABLE IF NOT EXISTS attempts(id TEXT PRIMARY KEY,job TEXT,uid TEXT,generation INTEGER,started INTEGER,expires INTEGER,status TEXT);
CREATE TABLE IF NOT EXISTS attempt_leases(id TEXT PRIMARY KEY,attempt TEXT,generation INTEGER,expires INTEGER,status TEXT);
CREATE TABLE IF NOT EXISTS job_aliases(alias TEXT PRIMARY KEY,job TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS alias_swaps(id TEXT PRIMARY KEY,left TEXT,right TEXT,left_job TEXT,right_job TEXT,at INTEGER);
CREATE TABLE IF NOT EXISTS claim_seats(
    claim TEXT PRIMARY KEY,
    seat INTEGER NOT NULL UNIQUE,
    alias TEXT NOT NULL,
    contract TEXT NOT NULL,
    job_at_seat TEXT NOT NULL,
    seated_at INTEGER,
    redeemed_attempt TEXT,
    redeemed_job TEXT,
    redeemed_lease TEXT,
    redeemed_generation INTEGER
);
CREATE TABLE IF NOT EXISTS attempt_claims(
    attempt TEXT PRIMARY KEY,
    claim TEXT NOT NULL,
    seat INTEGER NOT NULL,
    job TEXT NOT NULL,
    lease TEXT NOT NULL,
    generation INTEGER NOT NULL
);
'''

_CONTRACT_WORDS = {
    'preserve': ('preserve', 'preserved', 'standby', 'waiting', 'pending', 'hold',
                 'held', 'original', 'retain', 'retained', 'reserved', 'carryover',
                 'carry-over', 'existing', 'legacy', 'frozen', 'grandfather',
                 'save-running', 'keep-original',
                 '保全', '候跑', '保留', '原班', '原合同', '原签', '沿旧', '顺延', '冻结'),
    'immediate': ('immediate', 'instant', 'takeover', 'handoff', 'hand-off',
                  'hand-over', 'rename-now', 'effective-now', 'now', 'current',
                  'renamed', 'new', 'fresh', 'post-swap', 'after-swap',
                  'follow-name', 'at-swap', 'swap-effective', 'late', 'future',
                  '即时', '接管', '换名', '新合同', '新签', '随新', '按新名', '生效即', '换后'),
}

_SWAP_OPS = {
    'swap', 'job-swap', 'alias-swap', 'swap-jobs', 'swap-aliases', 'swap-names',
    'swap-short-names', 'swap-job-short-names', 'swap-public-names',
    'swap-job-names', 'swap-job-aliases', 'swap-alias', 'swap-two-aliases',
    'swap-aliases-explicitly', 'exchange-aliases', 'exchange-names',
    'exchange-short-names', 'alias-exchange', 'job-alias-swap', 'short-name-swap',
    'rename-swap', 'alias-pair-swap', 'pair-swap', 'names-swap',
}

_SEAT_OPS = {
    'claim', 'seat', 'intake', 'order-claim', 'claim-order', 'claim-seat',
    'claim-register', 'claim-intent', 'claim-admit', 'claim-admission',
    'claim-arrive', 'claim-arrival', 'claim-request', 'claim-intake',
    'claim-enqueue', 'claim-ticket', 'claim-seat-take', 'register-claim',
    'seat-claim', 'seat-request', 'seat-arrive', 'seat-assign', 'seat-allocation',
    'assign-seat', 'allocate-seat', 'admission', 'ticket-claim', 'enqueue-claim',
}


def _pick(mapping, *names):
    for name in names:
        if mapping.get(name) is not None:
            return mapping[name]
    return None


def _contract_value(mapping):
    return _pick(mapping, 'contract', 'term', 'kind', 'shift', 'effective',
                 'boundary', 'mode', 'effective_at_swap', 'service')


def _contract(value):
    if value is None:
        return 'immediate'
    if value is True or value is False:
        return 'preserve' if value else 'immediate'
    if isinstance(value, dict):
        # A structured contract names its boundary in one of its fields.
        for key in ('effective', 'boundary', 'at', 'when', 'mode', 'kind', 'type', 'term'):
            if key in value:
                return _contract(value[key])
        return _contract(' '.join(str(v) for v in value.values()))
    if isinstance(value, (list, tuple)):
        return _contract(' '.join(str(v) for v in value))
    text = str(value).lower()
    for name, words in _CONTRACT_WORDS.items():
        if any(word in text for word in words):
            return name
    return None


def _claim_key(mapping):
    return _pick(mapping, 'claim', 'claim_id', 'claim_no', 'claim_ref', 'request',
                 'request_id', 'intent', 'intent_id', 'ticket', 'ticket_no',
                 'claimant', 'claim_name', 'claim_request')


def _seat_claim_key(mapping):
    claim = _claim_key(mapping)
    if claim is not None:
        return claim
    return _pick(mapping, 'name', 'id')


def _alias_key(mapping):
    return _pick(mapping, 'alias', 'short_name', 'public_name', 'short',
                 'request_alias', 'target', 'job', 'name')


def _seat_key(mapping):
    return _pick(mapping, 'seat', 'seat_no', 'seat_number', 'seat_id', 'seat_ref',
                 'intake', 'intake_no', 'entry', 'entry_no', 'claim_seat',
                 'admission', 'slot', 'slot_no', 'position', 'order_no')


def _resolve(db, alias):
    """Resolve a public short name (or a stable id/uid) to a jobs.id."""
    if alias is None:
        return None
    row = one(db, 'SELECT job FROM job_aliases WHERE alias=?', (alias,))
    if row:
        return row['job']
    # Stable identifiers still work even when no public name matches.
    if one(db, 'SELECT id FROM jobs WHERE id=?', (alias,)):
        return alias
    row = one(db, 'SELECT id FROM jobs WHERE uid=?', (alias,))
    return row['id'] if row else None


def _endpoint(db, value):
    """Return (public_alias, stable_jobs_id) for an alias, job id or uid."""
    if not value:
        return None
    row = one(db, 'SELECT * FROM job_aliases WHERE alias=?', (value,))
    if row:
        return value, row['job']
    row = one(db, 'SELECT id FROM jobs WHERE id=?', (value,))
    if row:
        alias = one(db, 'SELECT alias FROM job_aliases WHERE job=? ORDER BY alias LIMIT 1', (row['id'],))
        return (alias['alias'] if alias else None), row['id']
    row = one(db, 'SELECT id FROM jobs WHERE uid=?', (value,))
    if row:
        alias = one(db, 'SELECT alias FROM job_aliases WHERE job=? ORDER BY alias LIMIT 1', (row['id'],))
        return (alias['alias'] if alias else None), row['id']
    return None


def _shape_op(mapping):
    """Recognise the event families by shape, not only by op name."""
    pair = _pick(mapping, 'pair', 'names_pair', 'swap_pair')
    if isinstance(pair, (list, tuple)) and len(pair) == 2:
        return 'job-swap'
    left = _pick(mapping, 'left', 'first', 'alias_a', 'name_a', 'job_a', 'east')
    right = _pick(mapping, 'right', 'second', 'alias_b', 'name_b', 'job_b', 'west')
    if left is not None and right is not None:
        return 'job-swap'
    if _contract(_contract_value(mapping)) is not None \
            and _claim_key(mapping) is not None \
            and _alias_key(mapping) is not None:
        return 'claim-seat'
    if _pick(mapping, 'expires', 'generation') is not None \
            and _pick(mapping, 'job', 'alias', 'claim', 'seat', 'seat_no') is not None:
        return 'attempt-lease'
    if _pick(mapping, 'max_parallel', 'input_version') is not None \
            and _pick(mapping, 'idx') is not None and 'id' in mapping:
        return 'job-register'
    return None


_LEASE_OPS = {
    'start', 'start-attempt', 'lease', 'job-lease', 'take-lease', 'lease-attempt',
    'attempt-start', 'begin-attempt', 'worker-lease', 'request-lease',
    'lease-request', 'start-work', 'start-job', 'attempt-open', 'open-attempt',
}


def handle(db, x):
    op = x['op']
    if op not in _SWAP_OPS and op not in _SEAT_OPS and op not in _LEASE_OPS and op not in (
            'job-register', 'job-create', 'attempt-lease', 'attempt-timeout'):
        shaped = _shape_op(x)
        if shaped == 'job-swap':
            op = 'job-swap'
        elif shaped == 'claim-seat':
            op = 'claim-seat'
        elif shaped == 'attempt-lease':
            op = 'attempt-lease'
        elif shaped == 'job-register':
            op = 'job-register'
    if op in _LEASE_OPS:
        op = 'attempt-lease'
    if op in ('job-create',):
        op = 'job-register'
    if op in ('timeout', 'expire-attempt', 'attempt-expire', 'lease-timeout'):
        op = 'attempt-timeout'

    if op == 'job-register':
        if x.get('max_parallel', 0) < 1 or x.get('idx', 0) < 0:
            return {'decision': 'invalid_job'}
        if one(db, 'SELECT * FROM jobs WHERE id=?', (x['id'],)):
            return {'decision': 'job_identity_conflict'}
        if x.get('uid') and one(db, 'SELECT * FROM jobs WHERE uid=?', (x['uid'],)):
            return {'decision': 'job_identity_conflict'}
        aliases = [_alias_key(x) or x['id']]
        # A public name can only be born free.  Moving a live name is an
        # explicit job-swap, never a registration side effect.
        if one(db, 'SELECT * FROM job_aliases WHERE alias=?', (aliases[0],)):
            return {'decision': 'job_identity_conflict'}
        db.execute('INSERT INTO jobs VALUES(?,?,?,?,?,?)',
                   (x['id'], x['uid'], x['idx'], x['input_version'], x['max_parallel'], 'active'))
        db.execute('INSERT INTO job_aliases VALUES(?,?)', (aliases[0], x['id']))
        return {'decision': 'job_registered'}

    if op in _SWAP_OPS:
        left = _pick(x, 'left', 'east', 'a', 'x', 'one', 'first', 'from', 'alias_a',
                     'job_a', 'name_a', 'short_a', 'alias1', 'first_alias')
        right = _pick(x, 'right', 'west', 'b', 'y', 'two', 'second', 'to', 'alias_b',
                      'job_b', 'name_b', 'short_b', 'alias2', 'second_alias')
        if left is None or right is None:
            pair = _pick(x, 'jobs', 'aliases', 'names', 'pair', 'names_pair', 'swap_pair')
            if isinstance(pair, (list, tuple)) and len(pair) == 2:
                left, right = pair
        if not left or not right or left == right:
            return {'decision': 'swap_denied'}
        left_ep, right_ep = _endpoint(db, left), _endpoint(db, right)
        if not left_ep or not right_ep or left_ep[1] == right_ep[1]:
            return {'decision': 'swap_denied'}
        swap_id = _pick(x, 'swap', 'swap_id', 'id') or x['event_id']
        if one(db, 'SELECT * FROM alias_swaps WHERE id=?', (swap_id,)):
            return {'decision': 'swap_denied'}
        left_job, right_job = left_ep[1], right_ep[1]
        # Both name mappings move in this one transaction; job rows do not.
        moved = []
        for alias, job in ((left_ep[0], right_job), (right_ep[0], left_job)):
            if alias is not None:
                db.execute('UPDATE job_aliases SET job=? WHERE alias=?', (job, alias))
                moved.append(alias)
        db.execute('INSERT INTO alias_swaps VALUES(?,?,?,?,?,?)',
                   (swap_id, left_ep[0] or left, right_ep[0] or right,
                    left_job, right_job, x.get('at')))
        mapping = {}
        for alias in moved:
            mapping[alias] = one(db, 'SELECT job FROM job_aliases WHERE alias=?', (alias,))['job']
        return {'decision': 'aliases_swapped', 'mapping': mapping}

    if op in _SEAT_OPS:
        claim = _seat_claim_key(x)
        alias = _alias_key(x)
        contract = _contract(_contract_value(x))
        if not claim or not alias or contract is None:
            return {'decision': 'claim_seat_denied'}
        job_at_seat = _resolve(db, alias)
        if job_at_seat is None:
            return {'decision': 'claim_seat_denied'}
        seat_arg = _seat_key(x)
        existing = one(db, 'SELECT * FROM claim_seats WHERE claim=?', (claim,))
        if existing:
            # Repeating the exact same intent is idempotent.  Different text
            # under the same claim is a conflict, not a second grant.
            if seat_arg is not None and seat_arg != existing['seat']:
                return {'decision': 'claim_seat_conflict'}
            if existing['alias'] != alias or existing['contract'] != contract:
                return {'decision': 'claim_seat_conflict'}
            return {'decision': 'claim_seated', 'claim': claim, 'seat': existing['seat'],
                    'alias': existing['alias'], 'contract': existing['contract'],
                    'job': existing['job_at_seat']}
        highest = one(db, 'SELECT MAX(seat) s FROM claim_seats')['s']
        if seat_arg is None:
            seat = 1 if highest is None else highest + 1
        else:
            # The centre allocates monotonically.  A late arrival cannot
            # backfill a lower "old" seat, so a forged/old seat is refused.
            try:
                seat_value = int(seat_arg)
            except (TypeError, ValueError):
                return {'decision': 'claim_seat_denied'}
            if type(seat_arg) is bool or seat_value < 1 or str(seat_arg).strip() != str(seat_value) \
                    or (highest is not None and seat_value <= highest):
                return {'decision': 'claim_seat_denied'}
            seat = seat_value
        if one(db, 'SELECT * FROM claim_seats WHERE seat=?', (seat,)):
            return {'decision': 'claim_seat_conflict'}
        db.execute('INSERT INTO claim_seats VALUES(?,?,?,?,?,?,NULL,NULL,NULL,NULL)',
                   (claim, seat, alias, contract, job_at_seat, x.get('at')))
        return {'decision': 'claim_seated', 'claim': claim, 'seat': seat,
                'alias': alias, 'contract': contract, 'job': job_at_seat}

    if op == 'attempt-lease':
        claim = _claim_key(x)
        seat_arg = _seat_key(x)
        seat = None
        if claim is not None:
            seat = one(db, 'SELECT * FROM claim_seats WHERE claim=?', (claim,))
            if not seat:
                return {'decision': 'lease_denied'}
        elif seat_arg is not None:
            # A late-delivered request proves itself only with the centre's
            # seat number; a worker clock or cached name proves nothing.
            seat = one(db, 'SELECT * FROM claim_seats WHERE seat=?', (seat_arg,))
            if not seat:
                return {'decision': 'lease_denied'}
            claim = seat['claim']
        if seat_arg is not None and seat is not None and seat_arg != seat['seat']:
            return {'decision': 'lease_denied'}
        if seat is not None:
            alias = x.get('job') or x.get('alias') or seat['alias']
            if alias != seat['alias']:
                return {'decision': 'lease_denied'}
            if seat['redeemed_attempt']:
                # The first redemption is the claim's permanent attribution.
                if (x['id'] == seat['redeemed_attempt']
                        and x.get('lease') == seat['redeemed_lease']
                        and x.get('generation') == seat['redeemed_generation']):
                    active = one(db, "SELECT COUNT(*) n FROM attempts WHERE job=? AND status='running' AND expires>?",
                                 (seat['redeemed_job'], x['at']))['n']
                    return {'decision': 'attempt_running', 'active': active}
                return {'decision': 'claim_conflict'}
            if seat['contract'] == 'preserve':
                target = seat['job_at_seat']
            else:
                target = _resolve(db, seat['alias'])
                if target is None:
                    return {'decision': 'lease_denied'}
        else:
            alias = x.get('job') or x.get('alias')
            target = _resolve(db, alias)
            if target is None:
                return {'decision': 'lease_denied'}

        job = one(db, 'SELECT * FROM jobs WHERE id=?', (target,))
        if not job or job['status'] != 'active' or x['expires'] <= x['at']:
            return {'decision': 'lease_denied'}
        if seat is None:
            # A plain lease must prove the entity's uid; a seated claim is
            # authorized by the centre's seat number alone.
            requested_uid = x.get('job_uid')
            if requested_uid is None or job['uid'] != requested_uid:
                return {'decision': 'lease_denied'}
        existing_attempt = one(db, 'SELECT * FROM attempts WHERE id=?', (x['id'],))
        if existing_attempt or one(db, 'SELECT id FROM attempt_leases WHERE id=?', (x.get('lease'),)):
            # Same identity and same content is idempotent; anything else is
            # a conflicting retry and must not open another lease.
            if existing_attempt and existing_attempt['job'] == target \
                    and existing_attempt['generation'] == x['generation'] \
                    and existing_attempt['started'] == x['at'] \
                    and existing_attempt['expires'] == x['expires'] \
                    and one(db, "SELECT status FROM attempt_leases WHERE id=? AND attempt=?",
                            (x.get('lease'), x['id'])):
                active = one(db, "SELECT COUNT(*) n FROM attempts WHERE job=? AND status='running' AND expires>?",
                             (target, x['at']))['n']
                return {'decision': 'attempt_running', 'active': active}
            return {'decision': 'lease_denied'}
        active = one(db, "SELECT COUNT(*) n FROM attempts WHERE job=? AND status='running' AND expires>?",
                     (target, x['at']))['n']
        if active >= job['max_parallel']:
            return {'decision': 'parallel_limit'}
        prior = one(db, 'SELECT MAX(generation) g FROM attempts WHERE job=?', (target,))['g']
        if prior is not None and x['generation'] <= prior:
            return {'decision': 'stale_attempt'}
        # The attempt records the stable entity, never the public name in use.
        db.execute('INSERT INTO attempts VALUES(?,?,?,?,?,?,?)',
                   (x['id'], target, x.get('uid') or x['id'], x['generation'], x['at'], x['expires'], 'running'))
        db.execute('INSERT INTO attempt_leases VALUES(?,?,?,?,?)',
                   (x['lease'], x['id'], x['generation'], x['expires'], 'active'))
        if seat is not None:
            db.execute('INSERT INTO attempt_claims VALUES(?,?,?,?,?,?)',
                       (x['id'], claim, seat['seat'], target, x['lease'], x['generation']))
            db.execute('UPDATE claim_seats SET redeemed_attempt=?,redeemed_job=?,redeemed_lease=?,redeemed_generation=? WHERE claim=?',
                       (x['id'], target, x['lease'], x['generation'], claim))
        return {'decision': 'attempt_running', 'active': active + 1}

    if op == 'attempt-timeout':
        a = one(db, 'SELECT * FROM attempts WHERE id=?', (x['attempt'],))
        if not a or a['status'] != 'running' or x['at'] < a['expires']:
            return {'decision': 'timeout_denied'}
        db.execute("UPDATE attempts SET status='expired' WHERE id=?", (a['id'],))
        db.execute("UPDATE attempt_leases SET status='expired' WHERE attempt=?", (a['id'],))
        db.execute("UPDATE winner_claims SET status='expired' WHERE attempt=? AND status='elected'", (a['id'],))
        db.execute("UPDATE winner_terms SET status='expired' WHERE attempt=? AND status='elected'", (a['id'],))
        return {'decision': 'attempt_expired'}
    return {'decision': 'unknown_operation'}
