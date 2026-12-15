import json
import logging
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from zipfile import ZipFile

import session_locks
import state_backups as sb

with patch("logging.handlers.TimedRotatingFileHandler", return_value=logging.NullHandler()):
    import control_bot as bot


DAY = "2026-12-01"
NEXT = "2026-12-02"
ROW = {"sent_at": "2026-12-01T10:00:00", "account": "example"}


class BackupTests(unittest.TestCase):
    def setUp(self):
        self.base = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(patch.object(session_locks, "LOCK_DIR", self.base / "locks"))
        self.path = self.base / "warmup_state.json"
        self.sent = self.base / sb.SENT

    def snapshot(self, path, day, value):
        raw = json.dumps(value).encode()
        path.write_bytes(raw)
        sb.protect(path, day)
        return raw

    def test_retains_last_seven_good_days_per_file_and_preserves_unrelated_files(self):
        self.snapshot(self.path, DAY, {"user": DAY})
        first = sb.archive(self.path, DAY)
        other = first.parent / "notes.txt"
        other.write_text("test")
        self.snapshot(self.path, NEXT, {"user": DAY})
        damaged = sb.archive(self.path, NEXT)
        damaged.write_bytes(b"broken")
        for day in range(3, 10):
            self.snapshot(self.path, f"2026-12-{day:02}", {"user": DAY})
        self.assertFalse(first.exists())
        self.assertTrue(other.is_file())
        self.assertEqual(len(sb.days(self.path)), 8)
        self.assertTrue(damaged.exists())
        self.assertEqual(sb.verify(self.path, "2026-12-03"), 1)
        self.assertFalse(sb.days(self.sent))

    def test_no_backup_of_unrelated_paths_or_sessions(self):
        for name in ("config.json", "friends.txt", "a.session", "proxies.txt"):
            with self.subTest(name=name), self.assertRaises(sb.BackupError):
                sb.protect(self.base / name, DAY)
        self.assertFalse((self.base / "backups").exists())

    def test_bad_inputs_never_overwrite_an_archive(self):
        self.snapshot(self.path, DAY, {"one": DAY})
        for raw in (b"", b"[]", b"\xff", b'{"a": "bad date"}', b"null"):
            self.path.write_bytes(raw)
            with self.assertRaises(sb.BackupError):
                sb.protect(self.path, DAY)
            self.assertEqual(sb.verify(self.path, DAY), 1)
        self.path.unlink()
        with self.assertRaises(sb.BackupError):
            sb.read_map(self.path)

    def test_bad_checksum_rejected_even_for_valid_json(self):
        self.snapshot(self.path, DAY, {"one": DAY})
        with ZipFile(sb.archive(self.path, DAY), "w") as archive:
            archive.writestr(self.path.name, b"{}")
            archive.comment = b"bad"
        with self.assertRaises(sb.BackupError):
            sb.compare(self.path, DAY)
        sb.protect(self.path, DAY)
        self.assertEqual(sb.verify(self.path, DAY), 1)

    def test_restore_saves_original_and_rejects_stale_comparison(self):
        self.snapshot(self.path, DAY, {"one": DAY})
        self.path.write_bytes(b"bad")
        plan = sb.compare(self.path, DAY)
        self.assertIsNone(plan.current_count)
        self.path.write_bytes(b"different")
        with self.assertRaisesRegex(sb.BackupError, "изменились"):
            sb.restore(self.path, DAY, plan.signature)
        self.assertEqual(self.path.read_bytes(), b"different")
        plan = sb.compare(self.path, DAY)
        self.assertEqual(sb.restore(self.path, DAY, plan.signature), 1)
        originals = list((self.base / "backups" / "before_restore").iterdir())
        self.assertEqual([p.read_bytes() for p in originals], [b"different"])
        self.assertEqual(sb.read_map(self.path), {"one": DAY})

    def test_restore_refuses_busy_profile(self):
        self.snapshot(self.path, DAY, {"one": DAY})
        plan = sb.compare(self.path, DAY)
        with session_locks.process_lock(self.base / "broadcast.lock"):
            with self.assertRaisesRegex(sb.BackupError, "Остановите"):
                sb.restore(self.path, DAY, plan.signature)
        self.assertFalse((self.base / "backups" / "before_restore").exists())

    def test_older_history_preserves_newer_recipients(self):
        self.snapshot(self.sent, DAY, {"@one": ROW})
        current = {"@one": ROW, "@two": {**ROW, "delivery_unknown": True}}
        self.sent.write_text(json.dumps(current))
        sb.checkpoint_sent(self.sent, self.sent.read_bytes(), NEXT)
        plan = sb.compare(self.sent, DAY)
        self.assertEqual((plan.current_count, plan.backup_count), (2, 1))
        self.assertEqual(sb.restore(self.sent, DAY, plan.signature), 2)
        self.assertEqual(sb.read_map(self.sent), current)

    def test_stale_bak_never_discards_last_delivery(self):
        original = self.snapshot(self.sent, DAY, {"@one": ROW})
        self.sent.with_suffix(".json.bak").write_bytes(original)
        latest = json.dumps({"@one": ROW, "@two": ROW}).encode()
        sb.checkpoint_sent(self.sent, latest, NEXT)
        self.sent.write_bytes(b"")
        with self.assertRaises(sb.BackupError):
            sb.compare(self.sent, DAY)
        self.assertEqual(sb.repair(self.sent), NEXT)
        self.assertEqual(self.sent.read_bytes(), latest)
        self.sent.unlink()
        sb.archive(self.sent, NEXT).write_bytes(b"broken")
        with self.assertRaises(sb.BackupError):
            sb.repair(self.sent)
        self.assertFalse(self.sent.exists())
        with self.assertRaises(sb.BackupError):
            sb.read_map(self.sent)

    def test_readable_but_truncated_history_needs_confirmation(self):
        self.snapshot(self.sent, DAY, {"@one": ROW})
        self.sent.write_bytes(b"{}")
        with self.assertRaises(sb.BackupError):
            sb.protect(self.sent, DAY)
        with self.assertRaises(sb.BackupError):
            sb.repair(self.sent)
        plan = sb.compare(self.sent, DAY)
        self.assertEqual(sb.restore(self.sent, DAY, plan.signature), 1)

    def test_bak_auto_repair_keeps_original(self):
        self.path.write_text("bad")
        backup = self.path.with_suffix(".json.bak")
        backup.write_text(json.dumps({"one": DAY}))
        self.assertEqual(sb.repair(self.path), ".bak")
        self.assertEqual(self.path.read_bytes(), backup.read_bytes())

    def test_repair_prefers_newer_verified_archive_to_old_bak(self):
        backup = self.path.with_suffix(".json.bak")
        backup.write_text(json.dumps({"one": DAY}))
        os.utime(backup, (1_650_000_000, 1_650_000_000))
        raw = self.snapshot(self.path, DAY, {"one": DAY, "two": DAY})
        self.path.write_bytes(b"bad")
        self.assertEqual(sb.repair(self.path), DAY)
        self.assertEqual(self.path.read_bytes(), raw)

    def test_failed_publication_leaves_last_archive(self):
        self.snapshot(self.path, DAY, {"one": DAY})
        self.path.write_bytes(b"{}")
        with patch.object(Path, "replace", side_effect=PermissionError), self.assertRaises(PermissionError):
            sb.protect(self.path, DAY)
        self.assertEqual(sb.verify(self.path, DAY), 1)
        self.assertFalse(list(self.base.rglob("*.tmp")))

    def test_bot_confirmation_is_one_time_private_and_bound_to_admin(self):
        self.snapshot(self.path, DAY, {"one": DAY})
        self.path.write_text("bad")
        (self.base / "config.json").write_text("{}")
        self.enterContext(patch.multiple(bot, ROOT_DIR=self.base, CLIENTS_DIR=self.base / "clients",
                                         _backup_actions={}))
        self.enterContext(patch.object(bot, "is_admin", return_value=True))
        self.enterContext(patch.object(bot, "register_chat", return_value=False))
        self.enterContext(patch.object(bot, "answer_callback"))
        send = self.enterContext(patch.object(bot, "send"))
        edit = self.enterContext(patch.object(bot, "edit"))

        def click(token, user=7, kind="private"):
            bot.handle_callback({"from": {"id": user}, "data": token,
                                 "message": {"chat": {"type": kind, "id": user}, "message_id": 11}})

        bot.handle_message({"chat": {"type": "private", "id": 7}, "from": {"id": 7}, "text": "/backups"})
        click(send.call_args.args[2][0][0]["callback_data"])
        for label in ("Проверить", "Сравнить"):
            button = edit.call_args.args[3][0][0]
            self.assertIn(label, button["text"])
            click(button["callback_data"])
        buttons = edit.call_args.args[3]
        cancelled = buttons[0][0]["callback_data"]
        click(buttons[1][0]["callback_data"])
        click(cancelled)
        self.assertEqual(self.path.read_text(), "bad")
        click(edit.call_args.args[3][0][0]["callback_data"])
        confirm = edit.call_args.args[3][0][0]["callback_data"]
        self.assertNotIn("one", edit.call_args.args[2])
        with patch.object(sb, "restore", wraps=sb.restore) as restore:
            click(confirm, 8)
            click(confirm, kind="group")
            with patch.object(bot, "is_admin", return_value=False):
                click(confirm)
            restore.assert_not_called()
            click(confirm)
            click(confirm)
            restore.assert_called_once()
        self.assertEqual(sb.read_map(self.path), {"one": DAY})
