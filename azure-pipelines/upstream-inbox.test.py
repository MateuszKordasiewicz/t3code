"""Real local Git/process coverage; no Azure, live T3 database, or model."""
import importlib.util
import json
import subprocess
import unittest
from unittest.mock import patch
from types import SimpleNamespace
from pathlib import Path

ROOT = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location('fixture', ROOT / 'upstream-sync-state.test.py')
fixture = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fixture)


class InboxTest(unittest.TestCase):
    setUp = fixture.StateTest.setUp
    git = fixture.StateTest.git
    state = fixture.StateTest.state
    success = fixture.StateTest.success

    def scan(self, key=None):
        result = subprocess.run(['python3', str(ROOT / 'upstream-inbox.py'), str(self.repo), *([key] if key else [])],
                                env=self.env, capture_output=True, text=True)
        return json.loads(self.success(result))

    def test_empty_trial_filter_restart_and_receipt(self):
        self.assertEqual(self.scan(), [])
        self.state('finalize', TARGET_REF='refs/heads/sync/azure-upstream-trial/retained', BUILD_BUILDID='41')
        self.assertEqual(self.scan(), [])
        self.state('finalize')
        first = self.scan()
        self.assertEqual(len(first), 1)
        # Every invocation uses a fresh Git client, including after an offline period.
        self.assertEqual(self.scan(), first)
        self.assertTrue(self.scan(first[0]['key']))
        self.success(self.state('ack', first[0]['incident'], 'failed', 'visible-message'))
        self.assertEqual(self.scan(), [])
        self.git('push', '-q', 'origin', f'{self.upstream}:main')
        recovered = self.scan()
        self.assertEqual(recovered[0]['state'], 'recovered')
        self.assertNotEqual(recovered[0]['key'], first[0]['key'])
        self.success(self.state('ack', first[0]['incident'], 'recovered', 'visible-recovery'))
        self.assertEqual(self.scan(), [])

    def test_decision_binding_claims_and_clarifications(self):
        spec = importlib.util.spec_from_file_location('detector', ROOT / 'upstream-inbox.py')
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        identifier = 'd' * 64
        pins = {'target': 'refs/heads/main', 'base': self.base}
        saved = {'pins': pins, 'status': 'awaiting-answer', 'deliveries': [], 'claim': None,
                 'presentation': [{'question': 'Preserve existing preferences?'}]}
        notice = {'incident': 'a' * 64, 'state': 'failed', 'receipt': {'state': 'failed'},
                  'record': {'pins': pins, 'run': '42', 'decisions': [module.decision.PREFIX + identifier]}}
        with patch.object(module.state, 'notices', return_value=[notice]), \
             patch.object(module.decision, 'load', return_value=('head', saved)), \
             patch.object(module.state, 'git', return_value=SimpleNamespace(stdout=f'{self.base}\trefs/heads/main')):
            first = module.scan()[0]
            saved['deliveries'] = [{'questions': saved['presentation']}]
            self.assertEqual(module.scan(), [])
            notice['receipt'] = None
            failure = module.scan()
            self.assertEqual(len(failure), 1)
            self.assertEqual(failure[0]['decision'], '')
            self.assertEqual(failure[0]['state'], 'failed')
            notice['receipt'] = {'state': 'failed'}
            saved['status'] = 'needs-clarification'
            self.assertEqual(module.scan(), [])  # Review alone is not a clearer question.
            saved['presentation'] = [{'question': 'Should existing users retain their saved preferences?'}]
            clearer = module.scan()[0]
            self.assertNotEqual(clearer['key'], first['key'])
            saved['claim'] = {'run': '43'}
            self.assertEqual(module.scan(), [])

    def test_scan_caches_main_head_across_multiple_decisions(self):
        spec = importlib.util.spec_from_file_location('detector', ROOT / 'upstream-inbox.py')
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        first_id, second_id = 'd' * 64, 'e' * 64
        pins = {'target': 'refs/heads/main', 'base': self.base}
        saved = {'pins': pins, 'status': 'awaiting-answer', 'deliveries': [], 'claim': None,
                 'presentation': [{'question': 'Preserve existing preferences?'}]}
        notice = {'incident': 'a' * 64, 'state': 'failed', 'receipt': {'state': 'failed'},
                  'record': {'pins': pins, 'run': '42',
                             'decisions': [module.decision.PREFIX + first_id, module.decision.PREFIX + second_id]}}
        with patch.object(module.state, 'notices', return_value=[notice]), \
             patch.object(module.decision, 'load', return_value=('head', saved)), \
             patch.object(module.state, 'git', return_value=SimpleNamespace(stdout=f'{self.base}\trefs/heads/main')) as git_call:
            events = module.scan()
        self.assertEqual({item['decision'] for item in events}, {first_id, second_id})
        self.assertEqual(git_call.call_count, 1)

    def test_new_question_is_not_hidden_by_an_incident_receipt(self):
        self.state('finalize')
        first = self.scan()[0]
        self.success(self.state('ack', first['incident'], 'failed', 'failure-message'))
        directory = self.root / 'sync'
        directory.mkdir()
        tree = self.git('rev-parse', f'{self.upstream}^{{tree}}').strip()
        candidate = self.git('commit-tree', tree, '-p', self.base, '-p', self.upstream, '-m', 'candidate').strip()
        self.env['CANDIDATE_COMMIT'] = candidate
        (directory / 'inputs').write_text(f'{self.base}\n{self.upstream}\n{candidate}\n')
        (directory / 'worker-report.json').write_text(json.dumps({'status': 'waiting', 'questions': [
            {'requestId': 'provider-request', 'questions': [{'id': 'settings', 'question': 'Preserve existing preferences?',
             'options': [{'label': 'Preserve'}, {'label': 'Reset'}]}]}]}))
        self.success(self.state('report', SYNC_DIR=str(directory), SYSTEM_JOBNAME='Repair', SYSTEM_JOBATTEMPT='1'))
        identifier = self.git('ls-remote', 'origin', fixture.PREFIX + 'decisions/*').split()[1].rsplit('/', 1)[1]
        self.state('finalize', BUILD_BUILDID='43', QUESTION_DECISIONS=identifier)
        question = self.scan()[0]
        self.assertEqual(question['decision'], identifier)
        self.success(self.state('ack', question['incident'], 'failed', 'old-failure-message'))
        self.assertEqual(self.scan(), [question])
        # A changed main must never re-present the stale product decision.
        self.git('push', '-q', 'origin', f'{self.upstream}:main')
        self.assertTrue(all(not value['decision'] for value in self.scan()))


if __name__ == '__main__':
    unittest.main()
