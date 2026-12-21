"""Recovery comparisons must catch missing activity even when the balance agrees."""
from copy import deepcopy
import unittest

from tools.transparent.scripts.compare_restore import compare


class Restore(unittest.TestCase):
    def setUp(self):
        self.publication = dict(inventory_only=False, anchors_checked=True, capacity_checked=True,
                                prefix='/transparent/v2', network='main', target=12,
                                history=dict(sha256='ab' * 32), details=dict(sha256='cd' * 32, unsealed_start=10))
        account = dict(balance=0, receipts=[dict(txid='old', height=1, index=0, amount=8)],
                       spends=[dict(txid='new', height=12, prev='old', index=0)], unspent=[],
                       details=[dict(txid='old', height=1, inputs=[], outputs=[8], fee=0),
                                dict(txid='new', height=12, inputs=[8], outputs=[7], fee=1)])
        self.expected = dict(target=12, network='main', accounts={'local': account})
        self.actual = dict(deepcopy(self.expected), complete=True)
        self.trace = dict(prefix='/transparent/v2', old_services_offline=True, cold_start=True,
                          public_lookups=0, old_route_attempts=0, history_sha256='ab' * 32,
                          details_sha256='cd' * 32, history_queries=1, archive_queries=1, recent_queries=1)

    def check(self):
        return compare(self.publication, self.expected, self.actual, self.trace)

    def test_exact_match_keeps_private_rows_out_of_the_report(self):
        self.actual['accounts']['local']['details'].reverse()
        report = self.check()
        self.assertEqual(report['counts']['details'], 2)
        self.assertNotIn('local', str(report))
        self.assertNotIn('txid', str(report))

    def test_zero_balance_does_not_hide_spent_history_or_wrong_details(self):
        account = self.actual['accounts']['local']
        for field in ('receipts', 'spends', 'details'):
            saved = account[field]
            for wrong in ([], saved * 2, [dict(saved[0], height=3)]):
                account[field] = wrong
                with self.assertRaisesRegex(ValueError, field):
                    self.check()
            account[field] = saved
        self.actual['accounts'].clear()
        with self.assertRaisesRegex(ValueError, 'account set'):
            self.check()

    def test_same_path_wrong_fleet_or_public_fallback_fails(self):
        for name, bad in [('history_sha256', 'ef' * 32), ('archive_queries', 0), ('old_route_attempts', 1),
                          ('public_lookups', 1), ('cold_start', False), ('old_services_offline', False)]:
            before = self.trace[name]
            self.trace[name] = bad
            with self.assertRaises(ValueError):
                self.check()
            self.trace[name] = before
