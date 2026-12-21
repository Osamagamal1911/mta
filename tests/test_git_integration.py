"""Real-git integration tests: temporary bare remote + clone, no mocks
for push_data/verify_remote. Only Binance fetch and Telegram upload
are faked; the fake upload asserts remote durability at call time."""

import hashlib
import json
import os
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
import main


def sh(*args, cwd=None):
    subprocess.run(args, cwd=cwd, check=True, capture_output=True, text=True)


def rows():
    return [{"strategyId": 1000 + i, "symbol": "BTCUSDT", "roi": float(i)}
            for i in range(3)]


class GitIntegrationTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        root = self.dir.name
        self.remote = os.path.join(root, "remote.git")
        self.work = os.path.join(root, "work")
        sh("git", "init", "-q", "--bare", "-b", "main", self.remote)
        sh("git", "clone", "-q", self.remote, self.work)
        sh("git", "config", "user.email", "t@t", cwd=self.work)
        sh("git", "config", "user.name", "t", cwd=self.work)
        os.makedirs(os.path.join(self.work, "data"))
        open(os.path.join(self.work, "manifest.jsonl"), "w").close()
        open(os.path.join(self.work, "data", ".gitkeep"), "w").close()
        sh("git", "add", "-A", cwd=self.work)
        sh("git", "commit", "-qm", "init", cwd=self.work)
        sh("git", "push", "-q", "-u", "origin", "main", cwd=self.work)
        self.old = (main.DATA, main.MANIFEST)
        main.DATA = self.work
        main.MANIFEST = os.path.join(self.work, "manifest.jsonl")
        os.environ["TG_TOKEN"] = "t"
        os.environ["TG_CHAT"] = "1"
        os.environ.pop("TG_TOPICS", None)
        self.uploads = []

    def tearDown(self):
        main.DATA, main.MANIFEST = self.old
        self.dir.cleanup()

    def remote_manifest(self):
        out = subprocess.run(
            ["git", "--git-dir", self.remote, "show", "main:manifest.jsonl"],
            capture_output=True, text=True)
        if out.returncode != 0:
            return []
        return [json.loads(l) for l in out.stdout.splitlines() if l.strip()]

    def fake_upload(self, token, chat, name, blob, caption, thread=None):
        # At upload time the entry and file must already be on the remote
        # with matching content hash.
        entries = self.remote_manifest()
        self.assertEqual(len(entries), 1, "manifest not on remote at upload")
        entry = entries[0]
        remote_blob = subprocess.run(
            ["git", "--git-dir", self.remote, "show", "main:" + entry["path"]],
            capture_output=True).stdout
        self.assertEqual(hashlib.sha256(remote_blob).hexdigest(),
                         entry["file_sha256"])
        self.assertEqual(remote_blob, blob)
        self.uploads.append(name)
        return {"message_id": 1, "message_thread_id": thread,
                "file_id": "fid", "file_unique_id": "u",
                "file_size": len(blob)}

    def break_remote(self):
        sh("git", "remote", "set-url", "origin",
           os.path.join(self.dir.name, "does-not-exist.git"), cwd=self.work)

    def fix_remote(self):
        sh("git", "remote", "set-url", "origin", self.remote, cwd=self.work)

    def test_push_failure_retry_then_recovery(self):
        self.break_remote()
        with mock.patch.object(main, "fetch", return_value=rows()), \
                mock.patch.object(main, "tg_upload",
                                  side_effect=self.fake_upload):
            with self.assertRaises(RuntimeError):
                main.once()
            self.assertEqual(self.uploads, [])  # Telegram never called
            self.assertEqual(self.remote_manifest(), [])
            # Same-process retry, push still broken.
            with self.assertRaises(RuntimeError):
                main.once()
            self.assertEqual(self.uploads, [])
            self.assertEqual(main.entries()[0]["status"], "github")
            # Remote recovers: pending snapshot resumes and completes.
            self.fix_remote()
            main.once()
        self.assertEqual(len(self.uploads), 1)
        remote = self.remote_manifest()
        self.assertEqual(remote[0]["status"], "complete")
        self.assertEqual(remote[0]["telegram"]["file_id"], "fid")

    def test_verify_remote_rejects_tampered_remote_file(self):
        with mock.patch.object(main, "fetch", return_value=rows()), \
                mock.patch.object(main, "tg_upload",
                                  side_effect=RuntimeError("tg down")):
            with self.assertRaises(RuntimeError):
                main.once()
        entry = main.entries()[0]
        self.assertEqual(entry["status"], "github")
        main.verify_remote(entry)  # genuine remote copy verifies
        entry = dict(entry, file_sha256="0" * 64)
        with self.assertRaises(RuntimeError):
            main.verify_remote(entry)


if __name__ == "__main__":
    unittest.main()
