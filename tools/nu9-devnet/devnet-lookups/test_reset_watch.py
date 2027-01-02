"""Check when the publisher's processor share changes."""
import unittest
from unittest.mock import patch

import reset_watch


class ShareTests(unittest.TestCase):
    def changes(self, health, weight):
        """What the watcher asks systemd to change, given the publisher's health and share."""
        with patch.object(reset_watch, "ask", return_value=health), \
                patch.object(reset_watch.subprocess, "check_output", return_value=weight + "\n"), \
                patch.object(reset_watch, "systemctl") as systemctl:
            reset_watch.share_processor()
        return [call.args[-1] for call in systemctl.call_args_list]

    def test_the_larger_share_lasts_only_while_status_rebuilds(self):
        rebuilding, serving = ({"products": {"status": {"ready": ready}}} for ready in (False, True))
        self.assertEqual(self.changes(None, "400"), ["CPUWeight=5000"])
        self.assertEqual(self.changes(rebuilding, "400"), ["CPUWeight=5000"])
        self.assertEqual(self.changes(rebuilding, "5000"), [])
        self.assertEqual(self.changes(serving, "5000"), ["CPUWeight=400"])
        self.assertEqual(self.changes(serving, "400"), [])


if __name__ == "__main__":
    unittest.main()
