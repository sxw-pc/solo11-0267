"""One-shot field-media burn delivery with device-evidence recovery.

The synthetic offline index result has to be burned onto a one-time field
medium.  The console ledger (``jobclaim.store``) only records business
decisions and can replay them; it can never replay a real medium write.  This
module therefore splits the world into two independent local SQLite databases:

* **console** -- the normal jobclaim ledger plus media recovery tables.  Every
  media decision is an event-sourced ``media`` command so ``store.replay``
  still rebuilds the console side deterministically.
* **device** -- a minimal synthetic burning device.  It only appends its
  journal, produces/reads actual burn receipts keyed by media slot, and owns
  an independent sample slot.  A receipt row is device-produced evidence; the
  console can only read it, never mint it.

The recovery rule is the core of the delivery: after a restart the console may
face two histories that leave its tables identical (A already sealed slot S,
or A still in flight with S empty).  Reading an empty slot is never proof that
the original request vanished.  The console must read the device's append
journal and slot receipt before any settlement, and it must never send a
second irreversible command to the same main slot while the ambiguity is
unresolved.  The formal piece is confirmed solely by a genuine device receipt
whose seal, digest and recipe authorization all match the committed job.
"""
from __future__ import annotations

import hashlib
import hmac
import json
import sqlite3

from .store import one, run

MAIN_SLOT = 'S'
SAMPLE_SLOT = 'T'

FORMAL_PURPOSE = 'formal'
TRIAL_PURPOSE = 'trial'

FIELD_SHIFT = 'field-shift'
SUPERVISOR = 'material-supervisor'

#: Mark carried by every discardable preview sample (Chinese business label).
PENDING_MARK = '待补正'

DEVICE_SEAL_PREFIX = 'jobclaim-media-device-v1'

# ---------------------------------------------------------------------------
# Console-side schema (registered with jobclaim.store so connect/replay own it)
# ---------------------------------------------------------------------------

SCHEMA = '''
CREATE TABLE IF NOT EXISTS media_grants(
    grant_id TEXT PRIMARY KEY,
    purpose TEXT NOT NULL,              -- formal | trial
    job TEXT,
    receipt TEXT,                       -- formal: accepted commit_receipts.id
    artifact TEXT,
    label TEXT,                         -- trial: distinct sample identifier
    mark TEXT,                          -- trial: 待补正
    recipe TEXT NOT NULL,               -- released job-recipe authorization
    digest TEXT NOT NULL,               -- authorized output digest
    slot TEXT NOT NULL,                 -- S (main) | T (independent sample)
    authorized_by TEXT NOT NULL,
    status TEXT NOT NULL,               -- authorized | consumed
    at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS media_requests(
    request_id TEXT PRIMARY KEY,        -- the irreversible burn request id (A)
    grant_id TEXT NOT NULL,
    purpose TEXT NOT NULL,
    job TEXT,
    slot TEXT NOT NULL,
    recipe TEXT NOT NULL,
    digest TEXT NOT NULL,
    label TEXT,
    mark TEXT,
    status TEXT NOT NULL,               -- sent | sealed | signed | handed | sample_taken
    event_id TEXT NOT NULL,
    sent_at INTEGER NOT NULL,
    device_receipt TEXT,                -- device receipt id once actually read
    observed_at INTEGER
);
CREATE TABLE IF NOT EXISTS media_observations(
    obs_id TEXT PRIMARY KEY,
    request_id TEXT NOT NULL,
    at INTEGER NOT NULL,
    state TEXT NOT NULL,                -- sealed | in_flight | unseen | tampered | mismatch
    receipt_id TEXT,
    detail TEXT
);
CREATE TABLE IF NOT EXISTS media_formal_deliveries(
    delivery_id TEXT PRIMARY KEY,
    job TEXT NOT NULL UNIQUE,           -- exactly one original formal result per job
    grant_id TEXT NOT NULL,
    request_id TEXT NOT NULL UNIQUE,
    device_receipt TEXT NOT NULL UNIQUE,
    slot TEXT NOT NULL,
    digest TEXT NOT NULL,
    signed_by TEXT NOT NULL,             -- material-supervisor
    signed_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS media_physical_pickups(
    pickup_id TEXT PRIMARY KEY,
    delivery_id TEXT NOT NULL UNIQUE,
    job TEXT NOT NULL,
    request_id TEXT NOT NULL,
    device_receipt TEXT NOT NULL,
    digest TEXT NOT NULL,
    consumer TEXT NOT NULL,
    handed_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS media_sample_pickups(
    pickup_id TEXT PRIMARY KEY,
    request_id TEXT NOT NULL UNIQUE,
    slot TEXT NOT NULL,
    label TEXT NOT NULL,
    mark TEXT NOT NULL,
    digest TEXT NOT NULL,
    consumer TEXT NOT NULL,
    issued_at INTEGER NOT NULL,
    taken_at INTEGER
);
'''


# ---------------------------------------------------------------------------
# Device receipt evidence seal (pure, deterministic)
# ---------------------------------------------------------------------------

def canonical_json(value) -> str:
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(',', ':'))


SEAL_FIELDS = ('device_id', 'receipt_id', 'slot', 'order_id', 'purpose',
               'job', 'grant_id', 'recipe', 'digest', 'device_at')


def compute_receipt_seal(receipt) -> str:
    """Device-produced content seal over the binding receipt fields."""
    base = canonical_json({k: receipt[k] for k in SEAL_FIELDS})
    return hashlib.sha256(f'{DEVICE_SEAL_PREFIX}|{base}'.encode('utf-8')).hexdigest()


def verify_device_receipt(receipt) -> bool:
    """Recompute the device seal; rejects tampered or fabricated-looking rows."""
    if not isinstance(receipt, dict):
        return False
    try:
        return hmac.compare_digest(receipt['seal'], compute_receipt_seal(receipt))
    except (KeyError, TypeError):
        return False


def order_payload_from_request(request_row) -> dict:
    """Project a console media_requests row into the device append-order shape."""
    return {
        'order_id': request_row['request_id'],
        'slot': request_row['slot'],
        'purpose': request_row['purpose'],
        'job': request_row['job'],
        'grant_id': request_row['grant_id'],
        'recipe': request_row['recipe'],
        'digest': request_row['digest'],
        'label': request_row['label'],
        'mark': request_row['mark'],
        'event_id': request_row['event_id'],
        'at': request_row['sent_at'],
    }


# ---------------------------------------------------------------------------
# Console event handler (invoked through jobclaim.store.run -> event ledger)
# ---------------------------------------------------------------------------

def _product_digest(db, artifact_id):
    """Recompute the whole finished product digest from every stored chunk."""
    artifact = one(db, 'SELECT * FROM artifacts WHERE id=?', (artifact_id,))
    if not artifact:
        return None, False
    chunks = db.execute(
        'SELECT part, content FROM artifact_chunks WHERE artifact=? ORDER BY part',
        (artifact_id,)).fetchall()
    closed = [row['part'] for row in chunks] == list(range(artifact['expected_parts']))
    if not closed:
        return '', False
    return hashlib.sha256(''.join(row['content'] for row in chunks).encode('utf-8')).hexdigest(), True


def _record_observation(db, obs_id, request_id, at, state, receipt, detail=None):
    db.execute(
        'INSERT INTO media_observations(obs_id,request_id,at,state,receipt_id,detail)'
        ' VALUES(?,?,?,?,?,?)',
        (obs_id, request_id, at, state,
         receipt['receipt_id'] if receipt else None,
         detail if detail is not None else (canonical_json(receipt) if receipt else None)))


def handle(db, x):
    op = x['op']
    if op == 'media-grant':
        return _grant(db, x)
    if op == 'media-send':
        return _send(db, x)
    if op == 'media-observe':
        return _observe(db, x)
    if op == 'media-sign':
        return _sign(db, x)
    if op == 'media-handover':
        return _handover(db, x)
    if op == 'media-sample-take':
        return _sample_take(db, x)
    return {'decision': 'unknown_operation'}


def _grant(db, x):
    grant_id, purpose = x['id'], x.get('purpose', FORMAL_PURPOSE)
    if one(db, 'SELECT grant_id FROM media_grants WHERE grant_id=?', (grant_id,)):
        return {'decision': 'media_grant_identity_conflict'}
    if purpose == FORMAL_PURPOSE:
        # One irreplaceable output needs exactly one valid job-recipe
        # authorization, and that authorization is grounded in the already
        # accepted commit receipt (the ack that commit.py only writes later).
        job, receipt_id, artifact_id = x.get('job'), x.get('receipt'), x.get('artifact')
        receipt = one(db, 'SELECT * FROM commit_receipts WHERE id=? AND job=?',
                      (receipt_id, job))
        artifact = one(db, 'SELECT * FROM artifacts WHERE id=?', (artifact_id,))
        if (x.get('slot') != MAIN_SLOT or not x.get('recipe') or not x.get('digest')
                or x.get('authorized_by') != 'control-room'):
            return {'decision': 'recipe_authorization_invalid'}
        if not receipt or receipt['status'] != 'accepted' or receipt['digest'] != x['digest'] \
                or receipt['artifact'] != artifact_id:
            return {'decision': 'formal_recipe_not_authorized'}
        if not artifact or artifact['status'] != 'verified' or artifact['digest'] != x['digest']:
            return {'decision': 'formal_recipe_not_authorized'}
        if one(db, 'SELECT grant_id FROM media_grants WHERE job=? AND purpose=?',
               (job, FORMAL_PURPOSE)):
            return {'decision': 'formal_grant_exists'}
        db.execute(
            'INSERT INTO media_grants(grant_id,purpose,job,receipt,artifact,label,mark,'
            'recipe,digest,slot,authorized_by,status,at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)',
            (grant_id, purpose, job, receipt_id, artifact_id, None, None,
             x['recipe'], x['digest'], MAIN_SLOT, x['authorized_by'], 'authorized', x['at']))
        return {'decision': 'media_grant_issued', 'grant_id': grant_id, 'purpose': purpose}
    if purpose == TRIAL_PURPOSE:
        # Reversible predictive preview printing is a separate authorization
        # held by the field shift; it must carry a distinct identity and the
        # mandatory 待补正 mark and lives in the independent sample slot.
        if (x.get('slot') != SAMPLE_SLOT or x.get('authorized_by') != FIELD_SHIFT
                or x.get('mark') != PENDING_MARK or not x.get('label')
                or not x.get('recipe') or not x.get('digest')):
            return {'decision': 'trial_authorization_invalid'}
        db.execute(
            'INSERT INTO media_grants(grant_id,purpose,job,receipt,artifact,label,mark,'
            'recipe,digest,slot,authorized_by,status,at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)',
            (grant_id, purpose, x.get('job'), None, None, x['label'], PENDING_MARK,
             x['recipe'], x['digest'], SAMPLE_SLOT, FIELD_SHIFT, 'authorized', x['at']))
        return {'decision': 'media_grant_issued', 'grant_id': grant_id, 'purpose': purpose,
                'label': x['label'], 'mark': PENDING_MARK}
    return {'decision': 'unknown_authorization_purpose'}


def _send(db, x):
    request_id, grant_id, at = x['id'], x['grant_id'], x['at']
    grant = one(db, 'SELECT * FROM media_grants WHERE grant_id=?', (grant_id,))
    if not grant:
        return {'decision': 'burn_grant_missing'}
    if one(db, 'SELECT request_id FROM media_requests WHERE request_id=?', (request_id,)):
        return {'decision': 'burn_request_identity_conflict'}
    # Console-local dedup is only a first fence: one authorization produces at
    # most one burn request.  Recovery still has to prove the device state.
    if one(db, 'SELECT request_id FROM media_requests WHERE grant_id=?', (grant_id,)):
        return {'decision': 'burn_already_sent'}
    if grant['status'] != 'authorized':
        return {'decision': 'burn_grant_consumed'}
    db.execute(
        'INSERT INTO media_requests(request_id,grant_id,purpose,job,slot,recipe,digest,'
        'label,mark,status,event_id,sent_at,device_receipt,observed_at)'
        ' VALUES(?,?,?,?,?,?,?,?,?,?,?,?,NULL,NULL)',
        (request_id, grant_id, grant['purpose'], grant['job'], grant['slot'],
         grant['recipe'], grant['digest'], grant['label'], grant['mark'], 'sent',
         x['event_id'], at))
    db.execute("UPDATE media_grants SET status='consumed' WHERE grant_id=?", (grant_id,))
    return {'decision': 'burn_request_sent', 'request_id': request_id,
            'slot': grant['slot'], 'purpose': grant['purpose'], 'digest': grant['digest']}


def _observe(db, x):
    request_id, at = x['request_id'], x['at']
    req = one(db, 'SELECT * FROM media_requests WHERE request_id=?', (request_id,))
    if not req:
        return {'decision': 'burn_request_unknown'}
    receipt = x.get('receipt')
    if receipt:
        if not verify_device_receipt(receipt):
            _record_observation(db, x['id'], request_id, at, 'tampered', receipt)
            return {'decision': 'receipt_seal_invalid', 'state': 'tampered'}
        if (receipt.get('order_id') != request_id
                or receipt.get('slot') != req['slot']
                or receipt.get('digest') != req['digest']
                or receipt.get('purpose') != req['purpose']):
            _record_observation(db, x['id'], request_id, at, 'mismatch', receipt)
            return {'decision': 'device_receipt_mismatch', 'state': 'mismatch'}
        _record_observation(db, x['id'], request_id, at, 'sealed', receipt)
        db.execute("UPDATE media_requests SET status='sealed', device_receipt=?, observed_at=?"
                   ' WHERE request_id=?', (receipt['receipt_id'], at, request_id))
        return {'decision': 'device_receipt_confirmed', 'state': 'sealed',
                'receipt_id': receipt['receipt_id'], 'digest': receipt['digest']}
    # No receipt in the slot yet.  The device append journal tells us whether
    # the original request actually reached the device and is still in flight;
    # an empty slot alone can never prove the request will never arrive.
    if x.get('order_present'):
        _record_observation(db, x['id'], request_id, at, 'in_flight', None)
        return {'decision': 'device_order_in_flight', 'state': 'in_flight'}
    _record_observation(db, x['id'], request_id, at, 'unseen', None)
    return {'decision': 'device_order_unseen', 'state': 'unseen'}


def _sign(db, x):
    delivery_id, request_id, at = x['id'], x['request_id'], x['at']
    if x.get('signed_by') != SUPERVISOR:
        return {'decision': 'role_denied'}
    req = one(db, 'SELECT * FROM media_requests WHERE request_id=?', (request_id,))
    if not req or req['purpose'] != FORMAL_PURPOSE:
        return {'decision': 'formal_request_unknown'}
    receipt = x.get('receipt')
    if not receipt:
        return {'decision': 'device_receipt_missing'}
    if not verify_device_receipt(receipt):
        return {'decision': 'device_receipt_seal_invalid'}
    if (receipt.get('order_id') != request_id or receipt.get('slot') != MAIN_SLOT
            or receipt.get('purpose') != FORMAL_PURPOSE
            or receipt.get('digest') != req['digest']):
        return {'decision': 'device_receipt_mismatch'}
    # The supervisor signs the one unique delivery contract for the job; a
    # repeated signing attempt must not create a second formal result.
    if one(db, 'SELECT delivery_id FROM media_formal_deliveries WHERE job=?', (req['job'],)):
        return {'decision': 'formal_delivery_exists'}
    if one(db, 'SELECT delivery_id FROM media_formal_deliveries WHERE delivery_id=?',
           (delivery_id,)):
        return {'decision': 'formal_delivery_identity_conflict'}
    if req['status'] != 'sealed' or req['device_receipt'] != receipt['receipt_id']:
        return {'decision': 'observation_required'}
    grant = one(db, 'SELECT * FROM media_grants WHERE grant_id=?', (req['grant_id'],))
    commit = one(db, 'SELECT * FROM commit_receipts WHERE id=? AND job=?',
                 (grant['receipt'], req['job'])) if grant else None
    if not grant or not commit or commit['status'] != 'accepted' \
            or commit['digest'] != receipt['digest']:
        return {'decision': 'formal_authorization_broken'}
    # The deliverer checks the WHOLE finished product against the released
    # instruction and the real device output -- never a duplicate job.
    product_digest, closed = _product_digest(db, grant['artifact'])
    artifact = one(db, 'SELECT * FROM artifacts WHERE id=?', (grant['artifact'],))
    if not closed or product_digest != receipt['digest'] or not artifact \
            or artifact['status'] != 'verified':
        return {'decision': 'finished_product_mismatch'}
    db.execute(
        'INSERT INTO media_formal_deliveries(delivery_id,job,grant_id,request_id,'
        'device_receipt,slot,digest,signed_by,signed_at) VALUES(?,?,?,?,?,?,?,?,?)',
        (delivery_id, req['job'], grant['grant_id'], request_id, receipt['receipt_id'],
         MAIN_SLOT, receipt['digest'], SUPERVISOR, at))
    db.execute("UPDATE media_requests SET status='signed' WHERE request_id=?", (request_id,))
    return {'decision': 'formal_result_signed', 'delivery_id': delivery_id,
            'job': req['job'], 'device_receipt': receipt['receipt_id'],
            'digest': receipt['digest'], 'signed_by': SUPERVISOR}


def _handover(db, x):
    pickup_id, delivery_id, consumer, at = x['id'], x['delivery'], x['consumer'], x['at']
    if not consumer:
        return {'decision': 'handover_denied'}
    delivery = one(db, 'SELECT * FROM media_formal_deliveries WHERE delivery_id=?', (delivery_id,))
    if not delivery:
        # The read ticket has not returned / A has not actually become a piece:
        # that instance has no physically obtainable object for the customer.
        return {'decision': 'formal_result_not_signed'}
    if one(db, 'SELECT pickup_id FROM media_physical_pickups WHERE delivery_id=?', (delivery_id,)):
        return {'decision': 'physical_already_handed'}
    if one(db, 'SELECT pickup_id FROM media_physical_pickups WHERE pickup_id=?', (pickup_id,)):
        return {'decision': 'pickup_identity_conflict'}
    db.execute(
        'INSERT INTO media_physical_pickups(pickup_id,delivery_id,job,request_id,'
        'device_receipt,digest,consumer,handed_at) VALUES(?,?,?,?,?,?,?,?)',
        (pickup_id, delivery_id, delivery['job'], delivery['request_id'],
         delivery['device_receipt'], delivery['digest'], consumer, at))
    db.execute("UPDATE media_requests SET status='handed' WHERE request_id=?",
              (delivery['request_id'],))
    return {'decision': 'physical_piece_handed', 'pickup_id': pickup_id,
            'delivery_id': delivery_id, 'device_receipt': delivery['device_receipt'],
            'digest': delivery['digest'], 'slot': MAIN_SLOT}


def _sample_take(db, x):
    pickup_id, request_id, consumer, at = x['id'], x['request'], x['consumer'], x['at']
    req = one(db, 'SELECT * FROM media_requests WHERE request_id=?', (request_id,))
    if not req or req['purpose'] != TRIAL_PURPOSE:
        return {'decision': 'sample_request_unknown'}
    if one(db, 'SELECT pickup_id FROM media_sample_pickups WHERE request_id=?', (request_id,)):
        return {'decision': 'sample_already_taken'}
    if req['status'] != 'sealed' or not req['device_receipt']:
        return {'decision': 'sample_not_burned'}
    if one(db, 'SELECT pickup_id FROM media_sample_pickups WHERE pickup_id=?', (pickup_id,)):
        return {'decision': 'pickup_identity_conflict'}
    db.execute(
        'INSERT INTO media_sample_pickups(pickup_id,request_id,slot,label,mark,digest,'
        'consumer,issued_at,taken_at) VALUES(?,?,?,?,?,?,?,?,?)',
        (pickup_id, request_id, req['slot'], req['label'], req['mark'] or PENDING_MARK,
         req['digest'], consumer, req['observed_at'] or req['sent_at'], at))
    db.execute("UPDATE media_requests SET status='sample_taken' WHERE request_id=?", (request_id,))
    return {'decision': 'sample_taken', 'pickup_id': pickup_id, 'label': req['label'],
            'mark': req['mark'] or PENDING_MARK, 'digest': req['digest'],
            'slot': req['slot']}


# ---------------------------------------------------------------------------
# Synthetic device: append-only journal + per-slot actual burn receipts
# ---------------------------------------------------------------------------

class MediaDeviceError(RuntimeError):
    """A physical-device level rejection (the synthetic hardware fence)."""

    def __init__(self, decision, detail=None):
        super().__init__(decision)
        self.decision = decision
        self.detail = detail or {}


DEVICE_SCHEMA = '''
CREATE TABLE IF NOT EXISTS device_meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS device_journal(
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    kind TEXT NOT NULL,
    order_id TEXT NOT NULL UNIQUE,
    slot TEXT NOT NULL,
    purpose TEXT NOT NULL,
    job TEXT,
    grant_id TEXT NOT NULL,
    recipe TEXT NOT NULL,
    digest TEXT NOT NULL,
    label TEXT,
    mark TEXT,
    event_id TEXT,
    at INTEGER NOT NULL,
    payload TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS slot_receipts(
    receipt_id TEXT PRIMARY KEY,
    device_id TEXT NOT NULL,
    slot TEXT NOT NULL,
    order_id TEXT NOT NULL UNIQUE,
    purpose TEXT NOT NULL,
    job TEXT,
    grant_id TEXT,
    recipe TEXT NOT NULL,
    digest TEXT NOT NULL,
    label TEXT,
    mark TEXT,
    seal TEXT NOT NULL,
    device_at INTEGER NOT NULL,
    payload TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS slot_receipts_slot_one ON slot_receipts(slot);
CREATE UNIQUE INDEX IF NOT EXISTS device_journal_formal_grant_one
    ON device_journal(grant_id) WHERE purpose='formal';
'''


class MediaDevice:
    """The two-DB driver's device half.

    The device surface is intentionally tiny: append an authorized burn order
    to its journal, let a burn complete and append the real slot receipt, and
    read receipts/orders back.  There is no update/delete API for evidence.
    """

    def __init__(self, path):
        self.path = str(path)
        self.db = sqlite3.connect(self.path, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.db.execute('PRAGMA busy_timeout=5000')
        self.db.executescript(DEVICE_SCHEMA)
        row = self.db.execute("SELECT value FROM device_meta WHERE key='device_id'").fetchone()
        if row is None:
            import secrets
            self.device_id = 'dev-' + secrets.token_hex(8)
            self.db.execute('INSERT INTO device_meta(key,value) VALUES(?,?)',
                            ('device_id', self.device_id))
        else:
            self.device_id = row['value']

    def close(self):
        self.db.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()

    # -- append-only journal ------------------------------------------------
    def append_order(self, order: dict):
        """Append an authorized burn order that reached the device.

        Same order id + same payload is idempotent (redelivery after restart).
        A new order id reusing one formal recipe authorization is refused by
        the device fence: one valid authorization drives one irreversible
        formal operation.
        """
        required = ('order_id', 'slot', 'purpose', 'grant_id', 'recipe', 'digest', 'at')
        missing = [k for k in required if order.get(k) is None]
        if missing:
            raise MediaDeviceError('order_invalid', {'missing': missing})
        existing = self.read_order(order['order_id'])
        encoded = canonical_json(order)
        if existing:
            if existing['payload'] == encoded:
                return existing
            raise MediaDeviceError('order_identity_conflict', {'order_id': order['order_id']})
        if order['purpose'] == FORMAL_PURPOSE and self.db.execute(
                "SELECT order_id FROM device_journal WHERE grant_id=? AND purpose='formal'",
                (order['grant_id'],)).fetchone():
            raise MediaDeviceError('device_authorization_already_logged',
                                   {'grant_id': order['grant_id']})
        self.db.execute(
            'INSERT INTO device_journal(kind,order_id,slot,purpose,job,grant_id,recipe,'
            'digest,label,mark,event_id,at,payload) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)',
            ('burn-order', order['order_id'], order['slot'], order['purpose'],
             order.get('job'), order['grant_id'], order['recipe'], order['digest'],
             order.get('label'), order.get('mark'), order.get('event_id'),
             order['at'], encoded))
        return self.read_order(order['order_id'])

    # -- physical burn completion (device-produced real evidence) -----------
    def seal_order(self, order_id: str, device_at: int, receipt_id: str = None):
        """Simulate the irreversible burn completing and append its receipt.

        A slot holds one write-once medium in this simulation, so a second
        receipt for the same slot is a physical impossibility and is refused.
        """
        order = self.read_order(order_id)
        if order is None:
            raise MediaDeviceError('unknown_burn_order', {'order_id': order_id})
        prior = self.db.execute('SELECT * FROM slot_receipts WHERE order_id=?',
                                (order_id,)).fetchone()
        if prior:
            return dict(prior)
        slot_holder = self.db.execute('SELECT * FROM slot_receipts WHERE slot=?',
                                      (order['slot'],)).fetchone()
        if slot_holder:
            raise MediaDeviceError('slot_already_sealed',
                                   {'slot': order['slot'], 'receipt_id': slot_holder['receipt_id']})
        rid = receipt_id or f'rcpt-{order_id}'
        receipt = {
            'receipt_id': rid,
            'device_id': self.device_id,
            'slot': order['slot'],
            'order_id': order_id,
            'purpose': order['purpose'],
            'job': order['job'],
            'grant_id': order['grant_id'],
            'recipe': order['recipe'],
            'digest': order['digest'],
            'label': order['label'],
            'mark': order['mark'],
            'device_at': device_at,
        }
        receipt['seal'] = compute_receipt_seal(receipt)
        receipt['payload'] = canonical_json(receipt)
        try:
            self.db.execute(
                'INSERT INTO slot_receipts(receipt_id,device_id,slot,order_id,purpose,job,'
                'grant_id,recipe,digest,label,mark,seal,device_at,payload)'
                ' VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
                (receipt['receipt_id'], receipt['device_id'], receipt['slot'],
                 receipt['order_id'], receipt['purpose'], receipt['job'],
                 receipt['grant_id'], receipt['recipe'], receipt['digest'],
                 receipt['label'], receipt['mark'], receipt['seal'],
                 receipt['device_at'], receipt['payload']))
        except sqlite3.IntegrityError as exc:  # hard unique fence
            raise MediaDeviceError('slot_already_sealed', {'error': str(exc)}) from exc
        return self.read_receipt(rid)

    # -- reads (the console's only view into the device) --------------------
    def read_slot(self, slot: str):
        row = self.db.execute('SELECT * FROM slot_receipts WHERE slot=?', (slot,)).fetchone()
        return dict(row) if row else None

    def read_order(self, order_id: str):
        row = self.db.execute('SELECT * FROM device_journal WHERE order_id=?', (order_id,)).fetchone()
        return dict(row) if row else None

    def read_receipt(self, receipt_id: str):
        row = self.db.execute('SELECT * FROM slot_receipts WHERE receipt_id=?',
                              (receipt_id,)).fetchone()
        return dict(row) if row else None

    def list_orders(self, purpose=None):
        sql = 'SELECT * FROM device_journal'
        args = ()
        if purpose:
            sql += ' WHERE purpose=?'
            args = (purpose,)
        sql += ' ORDER BY seq'
        return [dict(r) for r in self.db.execute(sql, args).fetchall()]

    def list_receipts(self, slot=None):
        sql = 'SELECT * FROM slot_receipts'
        args = ()
        if slot:
            sql += ' WHERE slot=?'
            args = (slot,)
        sql += ' ORDER BY device_at, receipt_id'
        return [dict(r) for r in self.db.execute(sql, args).fetchall()]

    def count_receipts(self, slot=None):
        if slot:
            return self.db.execute('SELECT COUNT(*) n FROM slot_receipts WHERE slot=?',
                                   (slot,)).fetchone()['n']
        return self.db.execute('SELECT COUNT(*) n FROM slot_receipts').fetchone()['n']


# ---------------------------------------------------------------------------
# Console-side recovery desk: the protocol the field delivery follows
# ---------------------------------------------------------------------------

class MediaConsole:
    """Console half of the burn delivery.

    Bound to the jobclaim console connection and a :class:`MediaDevice`.  All
    console mutations go through ``jobclaim.store.run`` so they are
    event-sourced and replayable.  The recovery/settlement path
    (``recover``/``supervisor_sign``/``handover_formal``/
    ``supervisor_read_spare_slot``) only reads device evidence; the forward
    setup helpers (``send_formal``/``print_trial_sample``) additionally drive
    the synthetic device's append and burn steps as the field driver would.
    """

    def __init__(self, db, device: MediaDevice):
        self.db = db
        self.device = device

    # -- authorization / forward send (used while setting up a new contract) -
    def grant_formal(self, *, event_id, grant_id, job, receipt, artifact,
                     recipe, digest, at, authorized_by='control-room'):
        from .store import run
        return run(self.db, 'media', {
            'event_id': event_id, 'op': 'media-grant', 'id': grant_id,
            'purpose': FORMAL_PURPOSE, 'job': job, 'receipt': receipt,
            'artifact': artifact, 'recipe': recipe, 'digest': digest,
            'slot': MAIN_SLOT, 'authorized_by': authorized_by, 'at': at})

    def send_formal(self, *, event_id, request_id, grant_id, at, forward_to_device=True):
        from .store import run
        result = run(self.db, 'media', {
            'event_id': event_id, 'op': 'media-send', 'id': request_id,
            'grant_id': grant_id, 'at': at})
        if result.get('decision') == 'burn_request_sent' and forward_to_device:
            req = one(self.db, 'SELECT * FROM media_requests WHERE request_id=?', (request_id,))
            self.device.append_order(order_payload_from_request(req))
        return result

    def authorize_trial(self, *, event_id, grant_id, label, recipe, digest, at,
                        job=None, authorized_by=FIELD_SHIFT, mark=PENDING_MARK):
        from .store import run
        return run(self.db, 'media', {
            'event_id': event_id, 'op': 'media-grant', 'id': grant_id,
            'purpose': TRIAL_PURPOSE, 'job': job, 'label': label, 'mark': mark,
            'recipe': recipe, 'digest': digest, 'slot': SAMPLE_SLOT,
            'authorized_by': authorized_by, 'at': at})

    def print_trial_sample(self, *, grant_event_id, send_event_id, observe_event_id,
                           grant_id, request_id, label, recipe, digest,
                           grant_at, send_at, device_at, observe_at, job=None):
        """Authorize, send and physically print the discardable preview sample."""
        grant = self.authorize_trial(
            event_id=grant_event_id, grant_id=grant_id, label=label, recipe=recipe,
            digest=digest, at=grant_at, job=job)
        if grant['decision'] != 'media_grant_issued':
            return {'grant': grant}
        sent = run(self.db, 'media', {
            'event_id': send_event_id, 'op': 'media-send', 'id': request_id,
            'grant_id': grant_id, 'at': send_at})
        if sent['decision'] != 'burn_request_sent':
            return {'grant': grant, 'send': sent}
        req = one(self.db, 'SELECT * FROM media_requests WHERE request_id=?', (request_id,))
        self.device.append_order(order_payload_from_request(req))
        receipt = self.device.seal_order(request_id, device_at=device_at,
                                          receipt_id=f'rcpt-{request_id}')
        observed = self.recover(request_id, at=observe_at, event_id=observe_event_id)
        return {'grant': grant, 'send': sent, 'receipt': receipt, 'observe': observed}

    def take_sample(self, *, pickup_id, request_id, consumer, at, event_id):
        from .store import run
        return run(self.db, 'media', {
            'event_id': event_id, 'op': 'media-sample-take', 'id': pickup_id,
            'request': request_id, 'consumer': consumer, 'at': at})

    # -- recovery after restart: resolve the two-history ambiguity -----------
    def recover(self, request_id: str, *, at: int, event_id: str):
        """Read the device for one unconfirmed request and record the verdict.

        The console reads the actual slot receipt by slot and the append
        journal for the request.  It never resends anything here: the
        returned state is ``sealed`` (device receipt proves A is a piece),
        ``in_flight`` (device holds A's order but no seal yet -- wait), or
        ``unseen`` (the device has no record -- still must not assume the
        original will never arrive).
        """
        from .store import run
        req = one(self.db, 'SELECT * FROM media_requests WHERE request_id=?', (request_id,))
        if not req:
            return {'decision': 'burn_request_unknown'}
        slot_row = self.device.read_slot(req['slot'])
        receipt = slot_row if slot_row and slot_row['order_id'] == request_id else None
        order = self.device.read_order(request_id)
        return run(self.db, 'media', {
            'event_id': event_id, 'op': 'media-observe', 'id': event_id,
            'request_id': request_id, 'at': at,
            'receipt': dict(receipt) if receipt else None,
            'order_present': order is not None})

    def supervisor_sign(self, *, delivery_id, request_id, at, event_id,
                        signed_by=SUPERVISOR):
        """The material supervisor reads the ticket and signs the one formal result.

        The receipt is read fresh from the device at signing time; a console
        success claim, a verified run or an offer can never substitute for it.
        """
        from .store import run
        slot_row = self.device.read_slot(MAIN_SLOT)
        receipt = dict(slot_row) if slot_row else None
        return run(self.db, 'media', {
            'event_id': event_id, 'op': 'media-sign', 'id': delivery_id,
            'request_id': request_id, 'at': at, 'signed_by': signed_by,
            'receipt': receipt})

    def handover_formal(self, *, pickup_id, delivery_id, consumer, at, event_id):
        from .store import run
        return run(self.db, 'media', {
            'event_id': event_id, 'op': 'media-handover', 'id': pickup_id,
            'delivery': delivery_id, 'consumer': consumer, 'at': at})

    def supervisor_read_spare_slot(self):
        """Read-only field-evidence check of the prepared sample slot.

        The supervisor role may inspect existing read evidence in the spare
        slot; this method performs no append and no sample production.
        """
        return self.device.read_slot(SAMPLE_SLOT)


def recovery_state(*, slot_receipt, order_present) -> str:
    """Pure policy helper for the ambiguity table after a crash."""
    if slot_receipt is not None:
        return 'sealed'
    if order_present:
        return 'in_flight'
    return 'unseen'


#: Device observation states from which a duplicate main-slot command is
#: never authorized by the recovery protocol.  ``sealed`` settles the original;
#: ``in_flight``/``unseen``/``tampered``/``mismatch`` leave the ambiguity open.
NO_SECOND_MAIN_BURN_STATES = ('sealed', 'in_flight', 'unseen', 'tampered', 'mismatch')


def may_reissue_main_burn(state: str) -> bool:
    """Safety gate for retrying an irreversible command to main slot S.

    While the two crash histories (A already written / A still in flight) are
    not both proven safe by device evidence, the answer is always False: the
    desk settles the original request from the real receipt instead of sending
    a second irreversible instruction.
    """
    return state not in NO_SECOND_MAIN_BURN_STATES
