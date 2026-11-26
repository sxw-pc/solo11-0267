import json,tempfile,unittest
from pathlib import Path
import jobclaim
from jobclaim.store import connect,run,replay,one,rows

ROOT=Path(__file__).resolve().parents[1]
class BusinessTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.path=Path(self.tmp.name)/'db.sqlite';self.db=connect(str(self.path))
    def tearDown(self):self.db.close();self.tmp.cleanup()
    def feed(self,name):
        commands=json.loads((ROOT/'fixtures'/name).read_text(encoding='utf-8'))
        return [run(self.db,v['command'],v['input']) for v in commands]
    def test_end_to_end_persists_independent_decisions(self):
        result=self.feed('path.json')
        self.assertGreaterEqual(len(result),10)
        self.assertEqual(one(self.db,"SELECT status FROM jobs WHERE id='job-a'")['status'],'committed')
        self.assertEqual(one(self.db,"SELECT status FROM artifacts WHERE id='art-a'")['status'],'verified')
    def test_failure_changes_result_without_erasing_prior_state(self):
        results=self.feed('path.json')
        self.assertIn('winner_denied',[r['decision'] for r in results])
        self.assertTrue(rows(self.db,'SELECT * FROM events'))
    def test_replay_and_event_conflict(self):
        self.feed('path.json')
        event=json.loads((ROOT/'fixtures'/'path.json').read_text(encoding='utf-8'))[0]
        self.assertEqual(run(self.db,event['command'],event['input']),json.loads(one(self.db,'SELECT result FROM events WHERE event_id=?',(event['input']['event_id'],))['result']))
        changed=dict(event['input'],op='changed')
        self.assertEqual(run(self.db,event['command'],changed)['decision'],'event_identity_conflict')
        report=replay(str(self.path))
        self.assertTrue(report['verified'],report['divergences'])
    def test_six_fixtures_are_runnable(self):
        for command in ['attempt', 'artifact', 'commit']:
            for kind in ('normal','failure'):
                with self.subTest(command=command,kind=kind):
                    db=connect(':memory:')
                    for v in json.loads((ROOT/'fixtures'/f'{command}_{kind}.json').read_text(encoding='utf-8')):
                        run(db,v['command'],v['input'])
                    self.assertGreaterEqual(one(db,'SELECT COUNT(*) n FROM events')['n'],1)
                    db.close()
    def test_module_origin(self):
        self.assertEqual(Path(jobclaim.__file__).resolve().parents[1],ROOT)
    def test_missing_chunk_blocks_winner_and_late_attempt_cannot_steal(self):
        events=json.loads((ROOT/'fixtures'/'path.json').read_text(encoding='utf-8'))
        for event in events[:5]:run(self.db,event['command'],event['input'])
        self.assertEqual(run(self.db,'artifact',{'event_id':'early-verify','op':'artifact-verify','id':'early','artifact':'art-a','at':4})['decision'],'artifact_rejected')
        self.assertEqual(run(self.db,'commit',{'event_id':'premature','op':'winner-elect','attempt':'a','artifact':'art-a','at':5})['decision'],'winner_denied')
        self.assertIsNone(one(self.db,"SELECT * FROM winner_claims WHERE job='job-a'"))
        self.assertEqual(run(self.db,'artifact',events[5]['input'])['decision'],'chunk_stored')
        self.assertEqual(run(self.db,'artifact',{'event_id':'verify-repaired','op':'artifact-verify','id':'repaired','artifact':'art-a','at':6})['decision'],'artifact_verified')
    def test_competing_verified_attempts_have_one_winner(self):
        events=json.loads((ROOT/'fixtures'/'path.json').read_text(encoding='utf-8'))
        for event in events[:11]:run(self.db,event['command'],event['input'])
        self.assertEqual(run(self.db,'commit',{'event_id':'elect-b','op':'winner-elect','attempt':'b','artifact':'art-b','at':10})['decision'],'winner_conflict')
        self.assertEqual(one(self.db,"SELECT attempt FROM winner_claims WHERE job='job-a'")['attempt'],'a')

print('module_file',jobclaim.__file__)
