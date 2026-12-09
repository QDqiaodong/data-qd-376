import hashlib
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from dispatch import Broker, Rejected


class BrokerTests(unittest.TestCase):
    def setUp(self):
        self.path = Path(self.enterContext(TemporaryDirectory())) / 'jobs.sqlite'
        self.broker = Broker(self.path)

    def test_release_keeps_old_job_and_persists_new_generation(self):
        broker = self.broker
        self.assertEqual(broker.dispatch('PUT', '/jobs/one', 'sample')['version'], 'v1')
        claim = broker.dispatch('POST', '/take/v1', {'worker': 'old'})
        broker.dispatch('PUT', '/version', 'v2')
        restored = Broker(self.path)
        self.assertEqual(restored.dispatch('PUT', '/jobs/two', 'more')['version'], 'v2')
        self.assertEqual(restored.dispatch('PUT', '/jobs/one', 'sample')['version'], 'v1')
        complete = {'worker': 'old', 'id': claim['id'], 'digest': hashlib.sha256(b'sample').hexdigest()}
        self.assertEqual(restored.dispatch('POST', '/finish/v1', complete), {'version': 'v1', 'digest': complete['digest']})
        self.assertEqual(restored.dispatch('POST', '/finish/v1', complete)['digest'], complete['digest'])

    def test_worker_cannot_claim_or_finish_other_generation(self):
        broker = self.broker
        broker.dispatch('PUT', '/jobs/one', 'sample')
        self.assertIsNone(broker.dispatch('POST', '/take/v2', {'worker': 'new'}))
        claim = broker.dispatch('POST', '/take/v1', {'worker': 'old'})
        self.assertEqual(claim, {'id': 'one', 'payload': 'sample'})
        self.assertEqual(broker.dispatch('POST', '/take/v1', {'worker': 'old'}), claim)
        self.assertIsNone(broker.dispatch('POST', '/take/v1', {'worker': 'other'}))
        completion = {'worker': 'new', 'id': 'one', 'digest': '0' * 64}
        with self.assertRaisesRegex(Rejected, 'different worker'):
            broker.dispatch('POST', '/finish/v2', completion)
        with self.assertRaisesRegex(Rejected, 'incorrect result'):
            broker.dispatch('POST', '/finish/v1', {**completion, 'worker': 'old'})
        self.assertIsNone(broker.dispatch('GET', '/jobs/one', None)['digest'])

    def test_id_conflict_leaves_prior_job_unchanged(self):
        self.broker.dispatch('PUT', '/jobs/one', 'sample')
        with self.assertRaisesRegex(Rejected, 'identity conflict'):
            self.broker.dispatch('PUT', '/jobs/one', 'other')
        self.assertEqual(self.broker.dispatch('POST', '/take/v1', {'worker': 'old'})['payload'], 'sample')
