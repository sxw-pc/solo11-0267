"""Two-database synthetic driver for the one-time field-media recovery.

The scenario is driven entirely with local SQLite files -- no network, no real
device.  Two independent databases play the two trust domains:

* console  : ``jobclaim.store`` event ledger (the existing job->artifact->winner
            ->commit-ack->delivery chain) plus the ``media`` console tables;
* device  : :class:`jobclaim.media.MediaDevice` -- an append-only journal,
            actual burn receipts read per media slot, and an independent
            sample slot ``T``; main slot ``S`` starts empty.

The same persisted console state is paired with two concretely runnable device
disk histories after a restart:

* ``written``  -- A's burn has already sealed slot S and produced receipt
                   ``rcpt-A-S`` (A 已写 S);
* ``inflight`` -- A's authorized order is appended in the device journal but S
                   still has no receipt (A 仍在路上未写); the seal lands later.

The tests close and reopen both databases to simulate the console and the
device restarting independently, and assert the accountable properties:
the marked discardable sample is collectible while the formal piece has no
physical object until the real device ticket returns; the main slot is burned
at most once; the in-flight A is sealed and settled from device evidence
alone; and the console ledger still replays deterministically.
"""
import hashlib
import json
import shutil
import sqlite3
import tempfile
import unittest
from pathlib import Path

from jobclaim import media
from jobclaim.store import connect, one, replay, rows, run

ROOT = Path(__file__).resolve().parents[1]

# art-a / 'helloworld' digest from fixtures/path.json (the released recipe output).
DIGEST_A = '936a185caaa266bb9cbe981e9e05cb78cd732b0b3280eb944412bb6f8f8f07af'
RECIPE_A = 'recipe-index-offline-v3'
GRANT_A = 'grant-formal-A'
REQ_A = 'burn-A'
RECEIPT_A = 'rcpt-A-S'

SAMPLE_GRANT = 'grant-trial-T1'
SAMPLE_REQ = 'trial-T1'
SAMPLE_LABEL = 'trial-preview-01'
SAMPLE_CONTENT = 'trial-sample::preview-01::discardable-pending-correction'
DIGEST_T = hashlib.sha256(SAMPLE_CONTENT.encode('utf-8')).hexdigest()

CONSUMER = 'customer-chen'


def a_order(*, at=13, event_id='evt-send-A', order_id=REQ_A,
            grant_id=GRANT_A, digest=DIGEST_A):
    """The canonical A burn order shared by both device disk histories."""
    return {
        'order_id': order_id,
        'slot': media.MAIN_SLOT,
        'purpose': media.FORMAL_PURPOSE,
        'job': 'job-a',
        'grant_id': grant_id,
        'recipe': RECIPE_A,
        'digest': digest,
        'event_id': event_id,
        'at': at,
    }


class ConsolePickupFramingTests(unittest.TestCase):
    """The opening framing: no accepted receipt before commit-ack lands."""

    def test_take_rejected_before_ack_stale_same_event_new_event_picks(self):
        with tempfile.TemporaryDirectory() as tmp:
            console_path = Path(tmp) / 'console.sqlite'
            db = connect(str(console_path))
            events = json.loads((ROOT / 'fixtures' / 'path.json').read_text(encoding='utf-8'))
            # Through winner-elect-a only: commit-ack (events[11]) has not landed.
            for item in events[:11]:
                run(db, item['command'], item['input'])

            take = dict(event_id='take-same', op='take', id='pickup-same',
                        job='job-a', receipt='receipt-a', consumer='reader',
                        at=12, until=40)
            denied = run(db, 'delivery', take)
            self.assertEqual(denied['decision'], 'output_not_committed')
            self.assertIsNone(one(db, "SELECT * FROM output_pickups WHERE id='pickup-same'"))

            ack = events[11]
            self.assertEqual(ack['input']['event_id'], 'ack-a')
            self.assertEqual(run(db, ack['command'], ack['input'])['decision'],
                             'job_committed')

            # The same business application retrying with the SAME event id
            # gets the ledger's stored denial replayed -- it does not re-run.
            self.assertEqual(run(db, 'delivery', dict(take)), denied)

            # Changing only the event id lets the re-send execute again; the
            # compliant pickup time now returns the concrete digest.
            ok = run(db, 'delivery', dict(take, event_id='take-after-ack'))
            self.assertEqual(ok['decision'], 'output_picked_up')
            self.assertEqual(ok['artifact'], 'art-a')
            self.assertEqual(ok['digest'], DIGEST_A)
            pickup = one(db, "SELECT * FROM output_pickups WHERE id='pickup-same'")
            self.assertEqual(pickup['receipt'], 'receipt-a')

            db.close()
            report = replay(str(console_path))
            self.assertTrue(report['verified'], report['divergences'])


class MediaRecoveryDiskTests(unittest.TestCase):
    def _build_console_base(self, path):
        """Identical console disk for both histories: full committed job plus
        the authorized-but-unconfirmed A burn request."""
        db = connect(str(path))
        events = json.loads((ROOT / 'fixtures' / 'path.json').read_text(encoding='utf-8'))
        for item in events:
            run(db, item['command'], item['input'])
        issued = run(db, 'media', {
            'event_id': 'evt-grant-A', 'op': 'media-grant', 'id': GRANT_A,
            'purpose': 'formal', 'job': 'job-a', 'receipt': 'receipt-a',
            'artifact': 'art-a', 'recipe': RECIPE_A, 'digest': DIGEST_A,
            'slot': media.MAIN_SLOT, 'authorized_by': 'control-room', 'at': 12})
        self.assertEqual(issued['decision'], 'media_grant_issued', issued)
        sent = run(db, 'media', {
            'event_id': 'evt-send-A', 'op': 'media-send', 'id': REQ_A,
            'grant_id': GRANT_A, 'at': 13})
        self.assertEqual(sent['decision'], 'burn_request_sent', sent)
        db.close()

    def _build_device_disk(self, path, history):
        """One of the two runnable device disk states."""
        dev = media.MediaDevice(path)
        dev.append_order(a_order())
        if history == 'written':
            dev.seal_order(REQ_A, device_at=14, receipt_id=RECEIPT_A)
        # 'inflight': the order is appended but no S receipt exists yet.
        self.assertEqual(dev.count_receipts(slot=media.MAIN_SLOT),
                         1 if history == 'written' else 0)
        dev.close()

    def _drive_history(self, history):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            base_console = root / 'console-base.sqlite'
            self._build_console_base(base_console)
            console_path = root / f'console-{history}.sqlite'
            device_path = root / f'device-{history}.sqlite'
            shutil.copy2(base_console, console_path)
            self._build_device_disk(device_path, history)
            h = history

            # ---- restart the console and the device independently -------
            db = connect(str(console_path))
            self.assertEqual(
                one(db, 'SELECT status FROM media_requests WHERE request_id=?', (REQ_A,))['status'],
                'sent')
            self.assertEqual(one(db, 'SELECT COUNT(*) n FROM media_observations')['n'], 0)
            db.close()

            db = connect(str(console_path))
            dev = media.MediaDevice(device_path)
            desk = media.MediaConsole(db, dev)

            # ---- first device read resolves the indistinguishable state --
            obs1 = desk.recover(REQ_A, at=15, event_id=f'm-{h}-obs-1')
            if history == 'written':
                self.assertEqual(obs1['state'], 'sealed', obs1)
                self.assertEqual(obs1['receipt_id'], RECEIPT_A)
                self.assertEqual(dev.read_slot(media.MAIN_SLOT)['order_id'], REQ_A)
            else:
                self.assertEqual(obs1['state'], 'in_flight', obs1)
                self.assertIsNone(dev.read_slot(media.MAIN_SLOT))
                self.assertIsNotNone(dev.read_order(REQ_A))
            self.assertEqual(dev.count_receipts(slot=media.MAIN_SLOT),
                             1 if history == 'written' else 0)
            self.assertEqual([o['order_id'] for o in dev.list_orders(purpose='formal')],
                             [REQ_A])

            # ---- the ambiguity gate: no second irreversible main command --
            # Console fence 1: a second request under the consumed grant.
            resend = run(db, 'media', {
                'event_id': f'm-{h}-send-A2', 'op': 'media-send', 'id': 'burn-A2',
                'grant_id': GRANT_A, 'at': 15})
            self.assertEqual(resend['decision'], 'burn_already_sent', resend)
            # Console fence 2: no second formal recipe authorization/contract
            # for the already committed job (no duplicate-job compensation).
            regent = run(db, 'media', {
                'event_id': f'm-{h}-grant-A2', 'op': 'media-grant', 'id': 'grant-A2',
                'purpose': 'formal', 'job': 'job-a', 'receipt': 'receipt-a',
                'artifact': 'art-a', 'recipe': RECIPE_A, 'digest': DIGEST_A,
                'slot': media.MAIN_SLOT, 'authorized_by': 'control-room', 'at': 15})
            self.assertEqual(regent['decision'], 'formal_grant_exists', regent)
            # Device fence: a new event/order id reusing the same formal grant
            # is refused at the append-only journal.
            with self.assertRaises(media.MediaDeviceError) as caught:
                dev.append_order(a_order(at=15, event_id=f'm-{h}-evt-A2', order_id='burn-A2'))
            self.assertEqual(caught.exception.decision, 'device_authorization_already_logged')
            for state in media.NO_SECOND_MAIN_BURN_STATES:
                self.assertFalse(media.may_reissue_main_burn(state))
            self.assertEqual(dev.count_receipts(slot=media.MAIN_SLOT),
                             1 if history == 'written' else 0)

            # ---- field shift: authorized reversible trial in spare slot T -
            trial = desk.print_trial_sample(
                grant_event_id=f'm-{h}-trial-grant',
                send_event_id=f'm-{h}-trial-send',
                observe_event_id=f'm-{h}-trial-obs',
                grant_id=SAMPLE_GRANT, request_id=SAMPLE_REQ,
                label=SAMPLE_LABEL, recipe='recipe-preview-01', digest=DIGEST_T,
                grant_at=16, send_at=16, device_at=17, observe_at=18, job='job-a')
            self.assertEqual(trial['grant']['decision'], 'media_grant_issued', trial)
            self.assertEqual(trial['send']['decision'], 'burn_request_sent', trial)
            self.assertEqual(trial['observe']['state'], 'sealed', trial)
            self.assertEqual(trial['receipt']['slot'], media.SAMPLE_SLOT)
            self.assertEqual(trial['receipt']['mark'], media.PENDING_MARK)
            self.assertNotEqual(trial['receipt']['digest'], DIGEST_A)

            taken = desk.take_sample(
                pickup_id=f'sample-pickup-{h}', request_id=SAMPLE_REQ,
                consumer=CONSUMER, at=19, event_id=f'm-{h}-trial-take')
            self.assertEqual(taken['decision'], 'sample_taken', taken)
            self.assertEqual(taken['mark'], '待补正')
            self.assertNotEqual(taken['digest'], DIGEST_A)
            sample_row = one(db, 'SELECT * FROM media_sample_pickups WHERE request_id=?',
                             (SAMPLE_REQ,))
            self.assertEqual((sample_row['label'], sample_row['mark'], sample_row['consumer']),
                             (SAMPLE_LABEL, '待补正', CONSUMER))
            self.assertIsNotNone(sample_row['taken_at'])
            dup_sample = desk.take_sample(
                pickup_id=f'sample-pickup-{h}-2', request_id=SAMPLE_REQ,
                consumer=CONSUMER, at=19, event_id=f'm-{h}-trial-take2')
            self.assertEqual(dup_sample['decision'], 'sample_already_taken')

            # Role separation: the supervisor may not mint a trial sample.
            sup_trial = run(db, 'media', {
                'event_id': f'm-{h}-sup-trial', 'op': 'media-grant',
                'id': f'grant-bad-trial-{h}', 'purpose': 'trial',
                'label': 'forbidden', 'mark': '待补正', 'recipe': 'preview-x',
                'digest': DIGEST_T, 'slot': media.SAMPLE_SLOT,
                'authorized_by': media.SUPERVISOR, 'at': 19})
            self.assertEqual(sup_trial['decision'], 'trial_authorization_invalid')
            # The prepared spare slot is only read back as field evidence by her.
            receipts_before_spare_read = dev.count_receipts()
            spare_evidence = desk.supervisor_read_spare_slot()
            self.assertEqual(spare_evidence['order_id'], SAMPLE_REQ)
            self.assertEqual(dev.count_receipts(), receipts_before_spare_read)

            # ---- the formal instance has no object before the ticket returns -
            early_hand = desk.handover_formal(
                pickup_id=f'hand-early-{h}', delivery_id=f'deliver-A-{h}',
                consumer=CONSUMER, at=20, event_id=f'm-{h}-hand-early')
            self.assertEqual(early_hand['decision'], 'formal_result_not_signed')
            if history == 'inflight':
                # Console already holds an accepted commit receipt and a
                # verified run -- neither substitutes for the device ticket.
                self.assertIsNotNone(
                    one(db, "SELECT id FROM commit_receipts WHERE status='accepted'"))
                early_sign = desk.supervisor_sign(
                    delivery_id=f'deliver-A-{h}', request_id=REQ_A, at=20,
                    event_id=f'm-{h}-sign-early')
                self.assertEqual(early_sign['decision'], 'device_receipt_missing')
                self.assertIsNone(one(db, 'SELECT * FROM media_formal_deliveries'))

            # ---- restart progression / in-flight sealing ----------------
            expected_states = ['sealed', 'sealed'] if history == 'written' \
                else ['in_flight', 'in_flight', 'sealed']
            if history == 'inflight':
                # Device restarts alone: journal and empty S survive on disk.
                dev.close()
                dev = media.MediaDevice(device_path)
                desk.device = dev
                obs2 = desk.recover(REQ_A, at=22, event_id=f'm-{h}-obs-2')
                self.assertEqual(obs2['state'], 'in_flight', obs2)
                self.assertEqual(dev.count_receipts(slot=media.MAIN_SLOT), 0)
                # The original in-flight A finally seals on the device.
                late = dev.seal_order(REQ_A, device_at=23, receipt_id=RECEIPT_A)
                self.assertEqual(late['digest'], DIGEST_A)
                self.assertTrue(media.verify_device_receipt(late))
                # Console restarts independently before the final read.
                db.close()
                db = connect(str(console_path))
                desk.db = db
                obs3 = desk.recover(REQ_A, at=24, event_id=f'm-{h}-obs-3')
                self.assertEqual(obs3['state'], 'sealed', obs3)
                self.assertEqual(obs3['receipt_id'], RECEIPT_A)
            else:
                # Written history: restart both sides and re-read the ticket.
                db.close()
                dev.close()
                db = connect(str(console_path))
                dev = media.MediaDevice(device_path)
                desk = media.MediaConsole(db, dev)
                obs2 = desk.recover(REQ_A, at=22, event_id=f'm-{h}-obs-2')
                self.assertEqual(obs2['state'], 'sealed', obs2)
                self.assertEqual(obs2['receipt_id'], RECEIPT_A)

            # ---- supervisor reads the real ticket and signs the one result -
            sign = desk.supervisor_sign(
                delivery_id=f'deliver-A-{h}', request_id=REQ_A, at=25,
                event_id=f'm-{h}-sign')
            self.assertEqual(sign['decision'], 'formal_result_signed', sign)
            self.assertEqual(sign['device_receipt'], RECEIPT_A)
            self.assertEqual(sign['digest'], DIGEST_A)
            deliveries = rows(db, 'SELECT * FROM media_formal_deliveries')
            self.assertEqual(len(deliveries), 1)
            self.assertEqual(deliveries[0]['job'], 'job-a')
            self.assertEqual(deliveries[0]['signed_by'], media.SUPERVISOR)

            sign_dup = desk.supervisor_sign(
                delivery_id=f'deliver-A-{h}', request_id=REQ_A, at=26,
                event_id=f'm-{h}-sign-dup')
            self.assertEqual(sign_dup['decision'], 'formal_delivery_exists', sign_dup)

            # ---- customer receives the single original formal piece -------
            hand = desk.handover_formal(
                pickup_id=f'hand-A-{h}', delivery_id=f'deliver-A-{h}',
                consumer=CONSUMER, at=26, event_id=f'm-{h}-hand')
            self.assertEqual(hand['decision'], 'physical_piece_handed', hand)
            self.assertEqual(hand['device_receipt'], RECEIPT_A)
            self.assertEqual(hand['digest'], DIGEST_A)
            hand_dup = desk.handover_formal(
                pickup_id=f'hand-A-{h}-2', delivery_id=f'deliver-A-{h}',
                consumer=CONSUMER, at=27, event_id=f'm-{h}-hand-dup')
            self.assertEqual(hand_dup['decision'], 'physical_already_handed')

            # ---- final accountable invariants ----------------------------
            self.assertEqual(dev.count_receipts(slot=media.MAIN_SLOT), 1)
            self.assertEqual([r['receipt_id'] for r in dev.list_receipts(slot='S')],
                             [RECEIPT_A])
            self.assertEqual([o['order_id'] for o in dev.list_orders(purpose='formal')],
                             [REQ_A])
            self.assertEqual(one(
                db, "SELECT COUNT(*) n FROM media_requests WHERE purpose='formal'")['n'], 1)
            self.assertEqual(one(db, 'SELECT COUNT(*) n FROM media_formal_deliveries')['n'], 1)
            self.assertEqual(one(db, 'SELECT COUNT(*) n FROM media_physical_pickups')['n'], 1)
            states = [r['state'] for r in rows(
                db, 'SELECT state FROM media_observations WHERE request_id=? ORDER BY rowid',
                (REQ_A,))]
            self.assertEqual(states, expected_states)
            self.assertEqual(one(
                db, 'SELECT purpose FROM media_requests WHERE request_id=?',
                (SAMPLE_REQ,))['purpose'], 'trial')

            db.close()
            dev.close()
            # Console-side replay rebuilds every media table from events; it
            # never replays (or touches) the device media writes.
            report = replay(str(console_path))
            self.assertTrue(report['verified'], report['divergences'])
            device_after_replay = media.MediaDevice(device_path)
            self.assertEqual(device_after_replay.count_receipts(slot='S'), 1)
            self.assertEqual(device_after_replay.count_receipts(slot='T'), 1)
            self.assertEqual(len(device_after_replay.list_orders(purpose='formal')), 1)
            device_after_replay.close()

    def test_two_indistinguishable_disk_histories_both_settle_once(self):
        for history in ('written', 'inflight'):
            with self.subTest(history=history):
                self._drive_history(history)


class MediaDeviceFenceTests(unittest.TestCase):
    def test_one_receipt_per_slot_and_one_authorization_per_formal_grant(self):
        with tempfile.TemporaryDirectory() as tmp:
            device_path = Path(tmp) / 'device.sqlite'
            dev = media.MediaDevice(device_path)
            dev.append_order(a_order())
            receipt = dev.seal_order(REQ_A, device_at=14, receipt_id=RECEIPT_A)
            self.assertTrue(media.verify_device_receipt(receipt))
            # Re-sealing the same order is idempotent.
            again = dev.seal_order(REQ_A, device_at=14, receipt_id=RECEIPT_A)
            self.assertEqual(again['receipt_id'], RECEIPT_A)

            # A genuinely different order cannot write the occupied main slot.
            dev.append_order(a_order(at=15, event_id='evt-send-B', order_id='burn-B',
                                     grant_id='grant-formal-B'))
            with self.assertRaises(media.MediaDeviceError) as caught:
                dev.seal_order('burn-B', device_at=15, receipt_id='rcpt-B')
            self.assertEqual(caught.exception.decision, 'slot_already_sealed')

            # A new event/order id under the same formal authorization is a
            # second irreversible instruction and is refused at the device.
            with self.assertRaises(media.MediaDeviceError) as caught2:
                dev.append_order(a_order(at=16, event_id='evt-send-A2', order_id='burn-A2'))
            self.assertEqual(caught2.exception.decision,
                             'device_authorization_already_logged')

            # The independent sample slot accepts its own distinct trial.
            dev.append_order({
                'order_id': SAMPLE_REQ, 'slot': media.SAMPLE_SLOT,
                'purpose': media.TRIAL_PURPOSE, 'job': 'job-a',
                'grant_id': SAMPLE_GRANT, 'recipe': 'recipe-preview-01',
                'digest': DIGEST_T, 'label': SAMPLE_LABEL, 'mark': media.PENDING_MARK,
                'event_id': 'evt-trial-send', 'at': 16})
            sample_receipt = dev.seal_order(SAMPLE_REQ, device_at=17,
                                            receipt_id='rcpt-trial-T1')
            self.assertEqual(sample_receipt['slot'], media.SAMPLE_SLOT)
            self.assertEqual(dev.count_receipts(), 2)
            self.assertEqual(dev.count_receipts(slot=media.MAIN_SLOT), 1)
            dev.close()

            # Evidence is durable across a device restart.
            reopened = media.MediaDevice(device_path)
            self.assertEqual(reopened.read_slot(media.MAIN_SLOT)['receipt_id'], RECEIPT_A)
            self.assertEqual(reopened.read_slot(media.SAMPLE_SLOT)['order_id'], SAMPLE_REQ)
            reopened.close()

    def test_recovery_state_classification(self):
        self.assertEqual(media.recovery_state(slot_receipt={'x': 1}, order_present=True),
                         'sealed')
        self.assertEqual(media.recovery_state(slot_receipt=None, order_present=True),
                         'in_flight')
        self.assertEqual(media.recovery_state(slot_receipt=None, order_present=False),
                         'unseen')


class TamperedReceiptTests(unittest.TestCase):
    def test_tampered_device_ticket_cannot_confirm_final_piece(self):
        case = MediaRecoveryDiskTests()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            console_path = root / 'console.sqlite'
            device_path = root / 'device.sqlite'
            case._build_console_base(console_path)
            case._build_device_disk(device_path, 'written')

            # Corrupt the device receipt row out of band (simulated damaged
            # ticket); the device seal must no longer validate.
            raw = sqlite3.connect(str(device_path))
            raw.execute('UPDATE slot_receipts SET digest=? WHERE receipt_id=?',
                        ('0' * 64, RECEIPT_A))
            raw.commit()
            raw.close()

            db = connect(str(console_path))
            dev = media.MediaDevice(device_path)
            desk = media.MediaConsole(db, dev)
            obs = desk.recover(REQ_A, at=15, event_id='m-tamper-obs')
            self.assertEqual(obs['decision'], 'receipt_seal_invalid')
            self.assertEqual(obs['state'], 'tampered')

            sign = desk.supervisor_sign(
                delivery_id='del-tamper', request_id=REQ_A, at=16,
                event_id='m-tamper-sign')
            self.assertEqual(sign['decision'], 'device_receipt_seal_invalid')
            self.assertIsNone(one(db, 'SELECT * FROM media_formal_deliveries'))
            self.assertEqual(
                one(db, 'SELECT status FROM media_requests WHERE request_id=?', (REQ_A,))['status'],
                'sent')

            db.close()
            dev.close()
            report = replay(str(console_path))
            self.assertTrue(report['verified'], report['divergences'])


if __name__ == '__main__':
    unittest.main(verbosity=2)
