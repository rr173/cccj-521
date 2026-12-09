import unittest

from settle.ids import notification_id, normalize_source
from settle.switchboard import Switchboard, UnknownReceiverError

from conftest_helpers import make_redis


class TestIds(unittest.TestCase):
    def test_deterministic(self):
        self.assertEqual(
            notification_id('A', 'job-1', 'finished'),
            notification_id('A', 'job-1', 'finished'),
        )

    def test_same_job_id_distinct_per_source(self):
        self.assertNotEqual(
            notification_id('A', 'shared', 'finished'),
            notification_id('B', 'shared', 'finished'),
        )

    def test_distinct_per_terminal_status(self):
        self.assertNotEqual(
            notification_id('A', 'j', 'finished'),
            notification_id('A', 'j', 'failed'),
        )

    def test_invalid_inputs(self):
        with self.assertRaises(ValueError):
            normalize_source('')
        with self.assertRaises(ValueError):
            notification_id('A', '', 'finished')
        with self.assertRaises(ValueError):
            notification_id('A', 'j', 'bogus')


class TestSwitchboard(unittest.TestCase):
    def setUp(self):
        self.redis = make_redis()
        self.sb = Switchboard(self.redis, 'A')

    def test_initialize_then_current(self):
        r = self.sb.initialize('old', 'http://old/')
        self.assertEqual(r.generation, 0)
        self.assertEqual(self.sb.current().receiver_id, 'old')
        self.assertTrue(self.sb.is_initialized)

    def test_double_initialize_rejected(self):
        self.sb.initialize('old', 'http://old/')
        with self.assertRaises(RuntimeError):
            self.sb.initialize('other', 'http://other/')

    def test_switch_advances_generation_and_keeps_history(self):
        self.sb.initialize('old', 'http://old/')
        g1 = self.sb.switch('new', 'http://new/')
        self.assertEqual(g1.generation, 1)
        self.assertEqual(self.sb.current().receiver_id, 'new')
        g2 = self.sb.switch('newer', 'http://newer/')
        self.assertEqual(g2.generation, 2)
        history = self.sb.history()
        self.assertEqual([r.generation for r in history], [0, 1, 2])
        self.assertEqual([r.receiver_id for r in history], ['old', 'new', 'newer'])
        # only the newest is active
        self.assertEqual([r.active for r in history], [False, False, True])
        # old generation remains resolvable for stable retry delivery
        self.assertEqual(self.sb.resolve(0).base_url, 'http://old')

    def test_switch_before_initialize_fails(self):
        with self.assertRaises(RuntimeError):
            self.sb.switch('new', 'http://new/')

    def test_unknown_generation(self):
        self.sb.initialize('old', 'http://old/')
        with self.assertRaises(UnknownReceiverError):
            self.sb.get_generation(99)

    def test_bad_url_rejected(self):
        with self.assertRaises(ValueError):
            self.sb.initialize('old', 'ftp://nope')

    def test_independent_sources_do_not_share_state(self):
        other = Switchboard(make_redis(), 'B')
        self.sb.initialize('old', 'http://old/')
        self.assertFalse(other.is_initialized)


if __name__ == '__main__':
    unittest.main()
