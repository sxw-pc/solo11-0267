import json
import tempfile
import unittest
from pathlib import Path

import jobclaim
from jobclaim import bundle
from jobclaim.store import connect, one, replay, rows, run

ROOT = Path(__file__).resolve().parents[1]
STEPS = json.loads((ROOT / 'fixtures' / 'portable_boot.json').read_text(encoding='utf-8'))


def mirror_files(west_target='../west/pool/current', east_target='../east/pool/current',
                 west_value='W', east_value='E'):
    return {
        'west/start': {'kind': 'link', 'value': '../runtime/start'},
        'east/start': {'kind': 'link', 'value': '../runtime/start'},
        'runtime/start': {'kind': 'file', 'value': 'policy audience/../policy'},
        'west/audience': {'kind': 'link', 'value': west_target},
        'east/audience': {'kind': 'link', 'value': east_target},
        'west/pool/policy': {'kind': 'file', 'value': west_value},
        'east/pool/policy': {'kind': 'file', 'value': east_value},
    }


class PortableBootTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.folder = Path(self.tmp.name)
        self.dbs = {}
        for scenario in ('frozen', 'following'):
            for side in ('issuer', 'bench'):
                self.dbs[f'{scenario}-{side}'] = connect(str(self.db_path(f'{scenario}-{side}')))

    def tearDown(self):
        for db in self.dbs.values():
            db.close()
        self.tmp.cleanup()

    def db_path(self, name):
        return self.folder / f'{name}.sqlite'

    def feed(self, scenario):
        results = []
        for step in STEPS:
            if step['scenario'] != scenario:
                continue
            db = self.dbs[f"{scenario}-{step['side']}"]
            command = step['input']
            if command.get('op') == 'bundle-import':
                # The transported record must be exactly what the desk signed.
                exported = bundle.payload(self.dbs[f'{scenario}-issuer'], command['id'])
                self.assertEqual(exported, command['bundle'])
            results.append(run(db, step['command'], command))
        return results

    def issuer_payload(self, scenario, bundle_id):
        flag = f'_issuer_fed_{scenario}'
        if not getattr(self, flag, False):
            for step in STEPS:
                if step['scenario'] == scenario and step['side'] == 'issuer':
                    run(self.dbs[f'{scenario}-issuer'], step['command'], step['input'])
            setattr(self, flag, True)
        return bundle.payload(self.dbs[f'{scenario}-issuer'], bundle_id)

    def issue_with_files(self, label, files, entries=('west/start', 'east/start')):
        db = connect(str(self.db_path(label)))
        self.addCleanup(db.close)
        run(db, 'mount', {'event_id': f'{label}-mount', 'op': 'mount', 'id': 'pool',
                          'revision': 0, 'files': files})
        result = run(db, 'bundle', {'event_id': f'{label}-issue', 'op': 'bundle-issue',
                                    'id': label, 'mount': 'pool', 'entries': list(entries),
                                    'contract': 'following', 'signer': 'lead'})
        return db, result, bundle.payload(db, label)

    def test_module_is_registered(self):
        self.assertIs(jobclaim.MODULES['bundle'], bundle)

    def test_frozen_contract_keeps_signed_policies_after_approved_remount(self):
        results = self.feed('frozen')
        # The mirror of the first five boot_alias commands reproduces the status quo.
        self.assertEqual([r['output'] for r in results[1:5]], ['default', 'default', 'W', 'E'])
        self.assertEqual((results[5]['decision'], results[5]['entities']), ('issued', 2))
        self.assertEqual(results[6]['decision'], 'imported')
        # Both crews boot from the carried bundle on an empty library.
        self.assertEqual((results[7]['executable'], results[7]['output']), ('runtime/start', 'W'))
        self.assertEqual((results[8]['executable'], results[8]['output']), ('runtime/start', 'E'))
        # The duty team's west-side remount is approved and recorded...
        self.assertEqual(results[9]['decision'], 'remounted')
        bench = self.dbs['frozen-bench']
        override = one(bench, 'SELECT target FROM bundle_overrides WHERE bundle=? AND link=?',
                       ('bundle-frozen', 'west/audience'))
        self.assertEqual(override['target'], '../east/pool/current')
        # ...yet the retracer's reboot of the west crew still reads the signed policy.
        self.assertEqual((results[10]['policy'], results[10]['output']), ('west/pool/policy', 'W'))
        # The bench never saw the original mount library.
        self.assertIsNone(one(bench, "SELECT * FROM runtime_mounts WHERE id='pool'"))
        for name in ('frozen-issuer', 'frozen-bench'):
            self.assertTrue(replay(str(self.db_path(name)))['verified'], name)

    def test_following_contract_tracks_authorized_remount(self):
        results = self.feed('following')
        self.assertEqual([r['output'] for r in results[1:5]], ['default', 'default', 'W', 'E'])
        self.assertEqual((results[5]['decision'], results[5]['entities']), ('issued', 2))
        self.assertEqual(results[6]['decision'], 'imported')
        # Two entries share one executable but read different policies.
        self.assertEqual((results[7]['executable'], results[7]['output']), ('runtime/start', 'W'))
        self.assertEqual((results[8]['executable'], results[8]['output']), ('runtime/start', 'E'))
        # Once the remount is accepted the same entry actually switches to E.
        self.assertEqual(results[9]['decision'], 'remounted')
        self.assertEqual((results[10]['policy'], results[10]['output']), ('east/pool/policy', 'E'))
        # A third entity holding the same bytes E exists only in a local scratch library.
        self.assertEqual(results[11]['decision'], 'mounted')
        bench = self.dbs['following-bench']
        self.assertIsNotNone(one(bench, "SELECT * FROM runtime_mounts WHERE id='scratch'"))
        self.assertIsNone(one(bench, "SELECT * FROM runtime_mounts WHERE id='pool'"))
        # The rehearsal authorization cannot adopt it as a bundle policy.
        self.assertEqual(results[12]['decision'], 'remount_denied')
        # The last valid local configuration still boots.
        self.assertEqual((results[13]['policy'], results[13]['output']), ('east/pool/policy', 'E'))
        self.assertEqual(len(rows(bench, 'SELECT * FROM bundle_boots')), 4)
        for name in ('following-issuer', 'following-bench'):
            self.assertTrue(replay(str(self.db_path(name)))['verified'], name)

    def test_missing_cyclic_or_escaping_links_fail_without_receipt(self):
        cases = {
            'missing': lambda record: record['links'].pop('west/audience'),
            'cyclic': lambda record: record['links'].update({'west/audience': '../west/audience'}),
            'escape': lambda record: record['links'].update({'west/audience': '../../outside'}),
        }
        for label, mutate in cases.items():
            with self.subTest(label=label):
                record = self.issuer_payload('following', 'bundle-following')
                mutate(record)
                db = connect(str(self.db_path(f'doctored-{label}')))
                self.addCleanup(db.close)
                imported = run(db, 'bundle', {'event_id': f'import-{label}', 'op': 'bundle-import',
                                              'id': record['id'], 'bundle': record})
                self.assertEqual(imported['decision'], 'imported')
                result = run(db, 'bundle', {'event_id': f'boot-{label}', 'op': 'bundle-boot',
                                            'id': f'boot-{label}', 'bundle': record['id'],
                                            'entry': 'west/start'})
                self.assertEqual(result['decision'], 'policy_unreadable')
                self.assertEqual(rows(db, 'SELECT * FROM bundle_boots'), [])
                self.assertTrue(replay(str(self.db_path(f'doctored-{label}')))['verified'], label)

    def test_request_replay_after_successful_import(self):
        results = self.feed('following')
        bench = self.dbs['following-bench']
        steps = [s for s in STEPS if s['scenario'] == 'following']
        import_step = next(s for s in steps if s['input'].get('op') == 'bundle-import')
        self.assertEqual(run(bench, 'bundle', import_step['input']), results[6])
        boot_step = next(s for s in steps if s['input']['event_id'] == 'follow-boot-west-2')
        self.assertEqual(run(bench, 'bundle', boot_step['input']), results[10])
        # A fresh event carrying an already used boot id is refused.
        duplicate = dict(boot_step['input'], event_id='follow-boot-west-2-again')
        self.assertEqual(run(bench, 'bundle', duplicate)['decision'], 'boot_denied')
        # The same event id with changed content conflicts.
        changed = dict(boot_step['input'], entry='east/start')
        self.assertEqual(run(bench, 'bundle', changed)['decision'], 'event_identity_conflict')
        self.assertTrue(replay(str(self.db_path('following-bench')))['verified'])

    def test_entity_cap_rejects_third_policy_without_leaving_a_product(self):
        files = mirror_files()
        files.update({
            'north/start': {'kind': 'link', 'value': '../runtime/start'},
            'north/audience': {'kind': 'link', 'value': '../north/pool/current'},
            'north/pool/policy': {'kind': 'file', 'value': 'N'},
        })
        db, result, record = self.issue_with_files(
            'cap-issuer', files, ('west/start', 'east/start', 'north/start'))
        self.assertEqual((result['decision'], result['entities']), ('entity_cap_exceeded', 3))
        # No half-finished bundle is left behind to be fetched.
        self.assertIsNone(one(db, 'SELECT * FROM bundles'))
        self.assertIsNone(record)
        self.assertTrue(replay(str(self.db_path('cap-issuer')))['verified'])

    def test_entities_dedupe_by_path_never_by_value(self):
        # Same bytes at two different paths remain two distinct entities.
        db, result, record = self.issue_with_files(
            'same-value', mirror_files(west_value='W', east_value='W'))
        self.assertEqual((result['decision'], result['entities']), ('issued', 2))
        self.assertEqual(record['entities'],
                         {'west/pool/policy': 'W', 'east/pool/policy': 'W'})
        # One entity used by both entries occupies a single slot.
        db, result, record = self.issue_with_files(
            'shared', mirror_files(west_target='../east/pool/current'))
        self.assertEqual((result['decision'], result['entities']), ('issued', 1))
        self.assertEqual(record['entities'], {'east/pool/policy': 'E'})
        self.assertEqual(record['entries']['west/start']['policy'], 'east/pool/policy')

    def test_desk_issues_at_most_one_bundle_per_mount(self):
        db, result, record = self.issue_with_files('limited', mirror_files())
        self.assertEqual(result['decision'], 'issued')
        again = run(db, 'bundle', {'event_id': 'limited-issue-2', 'op': 'bundle-issue',
                                   'id': 'limited-2', 'mount': 'pool',
                                   'entries': ['west/start'], 'contract': 'frozen',
                                   'signer': 'retracer'})
        self.assertEqual(again['decision'], 'bundle_limit')
        self.assertIsNone(bundle.payload(db, 'limited-2'))

    def test_import_and_boot_guards(self):
        db = connect(str(self.db_path('guards')))
        self.addCleanup(db.close)
        # Booting before any import is refused, as is an unknown entry.
        self.assertEqual(run(db, 'bundle', {'event_id': 'g1', 'op': 'bundle-boot', 'id': 'g1',
                                            'bundle': 'nope', 'entry': 'west/start'})['decision'],
                         'boot_denied')
        record = self.issuer_payload('following', 'bundle-following')
        self.assertEqual(run(db, 'bundle', {'event_id': 'g2', 'op': 'bundle-import',
                                            'id': record['id'], 'bundle': record})['decision'],
                         'imported')
        # Identical content imports idempotently; conflicting content is rejected.
        self.assertEqual(run(db, 'bundle', {'event_id': 'g3', 'op': 'bundle-import',
                                            'id': record['id'], 'bundle': record})['decision'],
                         'imported')
        tampered = json.loads(json.dumps(record))
        tampered['entities']['east/pool/policy'] = 'forged'
        self.assertEqual(run(db, 'bundle', {'event_id': 'g4', 'op': 'bundle-import',
                                            'id': record['id'], 'bundle': tampered})['decision'],
                         'bundle_conflict')
        self.assertEqual(run(db, 'bundle', {'event_id': 'g5', 'op': 'bundle-boot', 'id': 'g5',
                                            'bundle': record['id'], 'entry': 'north/start'})['decision'],
                         'entry_unreadable')
        # Only recorded audience links may be rehung.
        for link in ('west/start', 'runtime/audience', 'east/policy'):
            self.assertEqual(run(db, 'bundle', {'event_id': f'g6-{link}', 'op': 'bundle-remount',
                                                'bundle': record['id'], 'link': link,
                                                'target': '../east/pool/current'})['decision'],
                             'remount_denied')
        self.assertEqual(rows(db, 'SELECT * FROM bundle_overrides'), [])
        self.assertTrue(replay(str(self.db_path('guards')))['verified'])


if __name__ == '__main__':
    unittest.main()
