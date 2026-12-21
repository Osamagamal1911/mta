import hashlib
import json
import os
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
import main


def rows(n=3, roi=1.0):
    return [{"strategyId": 1000 + i, "symbol": "BTCUSDT", "roi": roi + i}
            for i in range(n)]


class CollectorTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.old_data, self.old_manifest = main.DATA, main.MANIFEST
        main.DATA = self.dir.name
        main.MANIFEST = os.path.join(self.dir.name, "manifest.jsonl")
        os.environ["TG_TOKEN"] = "t"
        os.environ["TG_CHAT"] = "1"
        os.environ.pop("TG_TOPICS", None)

    def tearDown(self):
        main.DATA, main.MANIFEST = self.old_data, self.old_manifest
        self.dir.cleanup()

    def fake_upload(self, token, chat, name, blob, caption, thread=None):
        return {"message_id": 7, "message_thread_id": thread,
                "file_id": "fid", "file_unique_id": "u",
                "file_size": len(blob)}

    def test_happy_path_marks_complete_after_both_destinations(self):
        order = []
        with mock.patch.object(main, "fetch", return_value=rows()), \
                mock.patch.object(main, "push_data",
                                  side_effect=lambda: order.append("push")), \
                mock.patch.object(main, "tg_upload",
                                  side_effect=lambda *a, **k:
                                  order.append("tg") or self.fake_upload(*a, **k)):
            main.once()
        # GitHub first, Telegram second, finalize push last.
        self.assertEqual(order, ["push", "push", "tg", "push"])
        entry = main.entries()[0]
        self.assertEqual(entry["status"], "complete")
        self.assertEqual(entry["telegram"]["file_id"], "fid")
        self.assertTrue(os.path.exists(os.path.join(self.dir.name,
                                                    entry["path"])))

    def test_telegram_failure_leaves_pending_then_resumes_without_refetch(self):
        with mock.patch.object(main, "fetch", return_value=rows()), \
                mock.patch.object(main, "push_data"), \
                mock.patch.object(main, "tg_upload",
                                  side_effect=RuntimeError("tg down")):
            with self.assertRaises(RuntimeError):
                main.once()
        entry = main.entries()[0]
        self.assertEqual(entry["status"], "github")  # durable, not complete
        # Next cycle: same content on Binance, Telegram back. Must resume
        # the pending entry, not skip it as a duplicate.
        with mock.patch.object(main, "fetch", return_value=rows()), \
                mock.patch.object(main, "push_data"), \
                mock.patch.object(main, "verify_remote"), \
                mock.patch.object(main, "tg_upload",
                                  side_effect=self.fake_upload) as up:
            main.once()
        self.assertEqual(up.call_count, 1)
        self.assertEqual(main.entries()[0]["status"], "complete")
        self.assertEqual(len(main.entries()), 1)

    def test_github_push_failure_never_touches_telegram(self):
        with mock.patch.object(main, "fetch", return_value=rows()), \
                mock.patch.object(main, "push_data",
                                  side_effect=RuntimeError("push down")), \
                mock.patch.object(main, "tg_upload") as up:
            with self.assertRaises(RuntimeError):
                main.once()
        up.assert_not_called()

    def test_push_failure_retry_never_uploads_before_durability(self):
        # 1. First attempt: flush ok, store push fails.
        pushes = [None, RuntimeError("push down")]
        def flaky_push():
            outcome = pushes.pop(0)
            if outcome:
                raise outcome
        with mock.patch.object(main, "fetch", return_value=rows()), \
                mock.patch.object(main, "push_data", side_effect=flaky_push), \
                mock.patch.object(main, "tg_upload") as up:
            with self.assertRaises(RuntimeError):
                main.once()
        up.assert_not_called()
        # Local state now holds a pending entry that is NOT on the remote.
        self.assertEqual(main.entries()[0]["status"], "github")
        # 2. Same process retries while push still fails: the local
        # pending entry must not be treated as remotely archived.
        with mock.patch.object(main, "fetch", return_value=rows()), \
                mock.patch.object(main, "push_data",
                                  side_effect=RuntimeError("still down")), \
                mock.patch.object(main, "verify_remote"), \
                mock.patch.object(main, "tg_upload") as up:
            with self.assertRaises(RuntimeError):
                main.once()
        up.assert_not_called()  # Telegram gets nothing before durability
        self.assertEqual(main.entries()[0]["status"], "github")
        # 3. Push recovers and remote verification passes: now, and only
        # now, the pending snapshot is uploaded and completed.
        with mock.patch.object(main, "fetch", return_value=rows()), \
                mock.patch.object(main, "push_data"), \
                mock.patch.object(main, "verify_remote") as verify, \
                mock.patch.object(main, "tg_upload",
                                  side_effect=self.fake_upload) as up:
            main.once()
        verify.assert_called()
        self.assertEqual(up.call_count, 1)
        self.assertEqual(main.entries()[0]["status"], "complete")

    def test_duplicate_of_any_stored_snapshot_is_skipped(self):
        with mock.patch.object(main, "fetch", return_value=rows()), \
                mock.patch.object(main, "push_data"), \
                mock.patch.object(main, "tg_upload",
                                  side_effect=self.fake_upload):
            main.once()
            main.once()  # identical content again
        self.assertEqual(len(main.entries()), 1)

    def test_validation_rejects_small_and_broken(self):
        main.MIN_BOTS = 1000
        payload = {"code": "000000", "success": True, "total": 2,
                   "data": rows(2)}
        with mock.patch.object(main.urllib.request, "urlopen") as u:
            u.return_value.__enter__.return_value.read.return_value = \
                json.dumps(payload).encode()
            with self.assertRaises(RuntimeError):
                main.fetch()

    def test_manifest_trailing_garbage_tolerated(self):
        with open(main.MANIFEST, "w") as fh:
            fh.write(json.dumps({"content_sha256": "a"}) + "\n")
            fh.write('{"truncated')
        self.assertEqual(len(main.entries()), 1)

    def test_next_slot(self):
        from datetime import datetime, timezone
        at = lambda h, m: datetime(2026, 12, 21, h, m, tzinfo=timezone.utc)
        self.assertEqual(main.next_slot(at(10, 30)), at(10, 52))
        self.assertEqual(main.next_slot(at(10, 53)), at(11, 22))


if __name__ == "__main__":
    unittest.main()
