import hashlib, json, sys, tempfile, time, unittest
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))
from bridge import Bridge

class BridgeTests(unittest.TestCase):

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.b = Bridge(self.root / 'project', self.root / 'transport')

    def tearDown(self):
        self.b.close()
        self.tmp.cleanup()

    def job(self, ident='test_job_001', op='health', args=None, expiry=None):
        p = self.b.transport / 'inbox' / f'{ident}.json'
        p.write_text(json.dumps({'v': 1, 'id': ident, 'op': op, 'args': args or {}, 'expires_unix': expiry or time.time() + 60}))
        self.b.tick()
        return json.loads((self.b.transport / 'outbox' / p.name).read_text())

    def test_health(self):
        self.assertTrue(self.job()['ok'])

    def test_unicode_roundtrip(self):
        self.assertTrue(self.job(op='file.write', args={'path': 'thai.txt', 'content': 'hello ไทย'})['ok'])
        self.assertEqual(self.job('test_read_001', 'file.read', {'path': 'thai.txt'})['result']['content'], 'hello ไทย')

    def test_traversal_denied(self):
        self.assertFalse(self.job(op='file.write', args={'path': '../x', 'content': 'x'})['ok'])

    def test_absolute_denied(self):
        self.assertFalse(self.job(op='file.read', args={'path': 'C:\\Windows\\x'})['ok'])

    def test_ads_denied(self):
        self.assertFalse(self.job(op='file.write', args={'path': 'x:stream', 'content': 'x'})['ok'])

    def test_reserved_device_denied(self):
        self.assertFalse(self.job(op='file.write', args={'path': 'NUL.txt', 'content': 'x'})['ok'])

    def test_expired_denied(self):
        self.assertFalse(self.job(expiry=time.time() - 60)['ok'])

    def test_shell_not_enabled(self):
        self.assertFalse(self.job(op='exec', args={'command': 'whoami'})['ok'])

    def test_replay_no_second_execution(self):
        result = self.job(op='file.write', args={'path': 'one.txt', 'content': 'one'})
        self.b.tick()
        self.assertEqual(result, json.loads((self.b.transport / 'outbox/test_job_001.json').read_text()))
        self.assertEqual(self.b.db.execute('select count(*) from jobs').fetchone()[0], 1)

    def test_conflicting_id_denied(self):
        self.job(op='file.write', args={'path': 'one.txt', 'content': 'one'})
        result = self.job(op='file.write', args={'path': 'two.txt', 'content': 'two'})
        self.assertFalse(result['ok'])
        self.assertFalse((self.b.sandbox / 'two.txt').exists())

    def test_oversize_denied(self):
        self.assertFalse(self.job(op='file.write', args={'path': 'large.txt', 'content': 'x' * 16001})['ok'])

    def test_no_overwrite(self):
        self.job(op='file.write', args={'path': 'one.txt', 'content': 'one'})
        self.assertFalse(self.job('test_second_1', 'file.write', {'path': 'one.txt', 'content': 'two'})['ok'])
        self.assertEqual((self.b.sandbox / 'one.txt').read_text(), 'one')

    def test_crash_uncertain_not_replayed(self):
        p = self.b.transport / 'inbox/test_crash_01.json'
        raw = json.dumps({'v': 1, 'id': 'test_crash_01', 'op': 'file.write', 'args': {'path': 'crash.txt', 'content': 'x'}, 'expires_unix': time.time() + 60}).encode()
        p.write_bytes(raw)
        self.b.db.execute('INSERT INTO jobs VALUES(?,?,?,NULL)', ('test_crash_01', hashlib.sha256(raw).hexdigest(), 'running'))
        self.b.db.commit()
        self.b.tick()
        self.assertFalse((self.b.sandbox / 'crash.txt').exists())
        self.assertIn('uncertain', json.loads((self.b.transport / 'outbox' / p.name).read_text())['error'])

    def test_partial_json_does_nothing(self):
        (self.b.transport / 'inbox/broken_job.json').write_text('{')
        self.b.tick()
        self.assertEqual(self.b.db.execute('select count(*) from jobs').fetchone()[0], 0)

    def test_completed_batch_does_not_starve_new_jobs(self):
        for i in range(205):
            ident = f'batch_job_{i:04}'
            (self.b.transport / 'inbox' / f'{ident}.json').write_text(json.dumps({'v': 1, 'id': ident, 'op': 'health', 'args': {}, 'expires_unix': time.time() + 60}))
        self.b.tick()
        self.b.tick()
        self.assertEqual(len(list((self.b.transport / 'outbox').glob('*.json'))), 205)
        self.assertEqual(len(list((self.b.transport / 'processed').glob('*.json'))), 205)
if __name__ == '__main__':
    unittest.main()
