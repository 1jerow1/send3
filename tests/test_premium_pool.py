import importlib
import json
import logging
import sqlite3
import sys
import tempfile
import unittest
from contextlib import ExitStack, closing
from datetime import date, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from telethon.errors import FloodWaitError, FrozenMethodInvalidError, PeerFloodError, UsernameNotOccupiedError
from telethon.errors import UserNotParticipantError, UserPrivacyRestrictedError
from telethon.tl.functions.channels import InviteToChannelRequest
from telethon.tl.functions.contacts import ResolveUsernameRequest
from telethon.tl.functions.messages import AddChatUserRequest
from telethon.tl.functions.help import GetAppConfigRequest
from telethon.tl.functions.updates import GetStateRequest
from telethon.tl.types import Channel, Chat, ChatPhotoEmpty, InputPeerUser, JsonNumber, JsonObject, JsonObjectValue, User

import clients
import session_locks


class ConnectedAccount:
    def __init__(self):
        self.premium = True
        self.frozen = False
        self.profile_error = None
        self.freeze_error = None
        self.resolve_username_error = UsernameNotOccupiedError(request=None)
        self.connected = True

    def is_connected(self):
        return self.connected

    async def connect(self):
        self.connected = True

    async def is_user_authorized(self):
        return True

    async def disconnect(self):
        self.connected = False

    async def get_me(self):
        if self.profile_error:
            raise self.profile_error
        return User(id=1, premium=self.premium)

    async def __call__(self, request):
        if isinstance(request, GetStateRequest):
            return None
        if isinstance(request, ResolveUsernameRequest) and request.username == "durova":
            if self.resolve_username_error:
                raise self.resolve_username_error
            return None
        if isinstance(request, GetAppConfigRequest):
            if self.freeze_error:
                raise self.freeze_error
            fields = [JsonObjectValue("freeze_since_date", JsonNumber(1))] if self.frozen else []
            return SimpleNamespace(config=JsonObject(fields))
        raise AssertionError(type(request))


class PremiumPoolTests(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls):
        directory = cls.enterClassContext(tempfile.TemporaryDirectory())
        cls.base = Path(directory)
        client = cls.base / "clients" / "test_client"
        client.mkdir(parents=True)
        with (
            patch.object(clients, "ROOT_DIR", cls.base),
            patch.object(clients, "CLIENTS_DIR", client.parent),
            patch.object(clients, "client_arg", return_value=client.name),
            patch.object(sys, "excepthook"),
        ):
            cls.broadcast = importlib.import_module("broadcast")
        cls.configured_no_premium_dir = cls.broadcast.NO_PREMIUM_DIR
        handler = cls.broadcast._file_handler
        logging.getLogger().removeHandler(handler)
        cls.broadcast._crash_log.removeHandler(handler)
        handler.close()

    def setUp(self):
        b = self.broadcast
        temp = self.enterContext(tempfile.TemporaryDirectory(dir=self.base))
        base = Path(temp)
        sessions = base / "sessions"
        sessions.mkdir()
        self.session = sessions / "account.session"
        self.session.write_bytes(b"test session")
        self.target = base / "no_premium_sessions" / self.session.name
        self.bin = base / "recycle_bin"
        self.bin.mkdir()
        self.enterContext(patch.object(b, "recycle_files", self.recycle, create=True))
        self.enterContext(patch.multiple(
            b,
            BASE_DIR=base,
            SESSIONS_DIR=sessions,
            NO_PREMIUM_DIR=self.target.parent,
            **{name: base / getattr(b, name).name for name in vars(b) if name.endswith("_PATH")},
            PHOTOS_DIR=base / "photos",
            REPORTS_DIR=base / "reports",
        ))
        self.enterContext(patch.object(session_locks, "LOCK_DIR", base / "locks"))
        self.alerts = self.enterContext(patch.object(b, "alert_pool_events", new_callable=AsyncMock))
        self.client = ConnectedAccount()
        self.name = str(self.session.with_suffix(""))
        locks = self.enterContext(ExitStack())
        locks.enter_context(session_locks.session_path_lock(self.session))
        self.locks = locks
        self.pool = {self.name: {
            "session_name": self.name, "client": self.client, "proxy": None, "session_lock": locks,
        }}

    async def test_daily_check_recovers_recent_history_and_blocks_when_no_exact_copy_exists(self):
        b = self.broadcast
        with patch.multiple(b, alert=AsyncMock(), resolve_alert=AsyncMock()):
            await b.mark_friend_sent("@one", self.name)
            await b.mark_friend_sent("@two", self.name)
            b.SENT_PATH.write_bytes(b"")
            self.assertTrue(await b.maintain_backups())
            self.assertEqual(b.load_sent_friends(), {"@one", "@two"})
            b.alert.assert_awaited_once()
            self.assertIn("Восстановлены", b.alert.await_args.args[0])
            b.SENT_PATH.write_bytes(b"broken")
            b.state_backups.archive(b.SENT_PATH, date.today().isoformat()).write_bytes(b"broken")
            self.assertFalse(await b.maintain_backups())
            self.assertEqual(b.SENT_PATH.read_bytes(), b"broken")
            self.assertIn("/backups", b.alert.await_args.args[0])

    async def test_backup_failure_prevents_connection_and_cleanup(self):
        b = self.broadcast
        b.STATE_PATH.write_bytes(b"")
        with patch.multiple(b, load_config=lambda: {}, alert=AsyncMock(), delete_idle_sessions=AsyncMock(),
                            sync_pool=AsyncMock()), patch.object(b.asyncio, "sleep", side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                await b.main()
            b.sync_pool.assert_not_awaited()
            b.delete_idle_sessions.assert_not_awaited()
            b.alert.assert_awaited_once()

    async def test_unreadable_activity_does_not_disable_broadcast_or_reset_progress(self):
        b = self.broadcast
        b.ACTIVITY_PATH.write_bytes(b"")
        with patch.object(b, "alert", new=AsyncMock()):
            self.assertTrue(await b.maintain_backups())
            stats = await b.run_account_activity({"account_activity": {"enabled": True}}, self.pool, [])
        self.assertEqual(stats["errors"], 1)
        self.assertEqual(b.ACTIVITY_PATH.read_bytes(), b"")

    async def test_new_file_gets_snapshot_and_corrupt_primary_does_not_replace_valid_backup(self):
        b = self.broadcast
        await b.get_account_day_index(self.name)
        self.assertEqual(b.state_backups.verify(b.WARMUP_PATH, date.today().isoformat()), 1)
        original = b.WARMUP_PATH.read_bytes()
        backup = b._map_backup_path(b.WARMUP_PATH)
        backup.write_bytes(original)
        b.WARMUP_PATH.write_bytes(b"damaged")
        b.save_json_map(b.WARMUP_PATH, {"account": "2026-10-10"})
        self.assertEqual(backup.read_bytes(), original)

    def test_no_premium_folder_is_shared_at_project_root(self):
        self.assertEqual(self.configured_no_premium_dir, self.base / "no_premium_sessions")

    def recycle(self, paths):
        self.assertFalse(self.client.connected)
        for path in paths:
            path.replace(self.bin / path.name)

    def make_sqlite_session(self):
        self.session.unlink()
        with closing(sqlite3.connect(self.session)) as db:
            with db:
                db.execute("CREATE TABLE sessions (auth_key BLOB)")
                db.execute("INSERT INTO sessions VALUES (?)", (b"test key",))

    async def test_moves_session_when_connected_account_loses_premium(self):
        await self.broadcast.sync_pool({}, self.pool)
        self.assertIn(self.name, self.pool)
        self.client.premium = None

        skipped = await self.broadcast.sync_pool({}, self.pool)

        self.assertFalse(self.pool)
        self.assertFalse(self.client.connected)
        self.assertFalse(self.session.exists())
        self.assertEqual(self.target.read_bytes(), b"test session")
        self.assertEqual([row["status"] for row in skipped], ["no_premium"])
        self.assertEqual(self.alerts.await_args.args[2], [self.name])

    async def test_frozen_lookup_keeps_session_until_a_completed_day_without_sends(self):
        b = self.broadcast
        self.client.resolve_username_error = FrozenMethodInvalidError(request=None)
        self.make_sqlite_session()
        noon = datetime(2026, 12, 6, 12)
        with patch.object(b, "datetime", wraps=datetime) as clock, patch.object(b, "alert", new=AsyncMock()):
            clock.now.return_value = noon
            await b.record_account_day(self.name, sent=1)
            skipped = await b.sync_pool({}, self.pool)
            await b.delete_idle_sessions({}, self.pool)

            self.assertTrue(self.session.is_file())
            self.assertEqual([row["status"] for row in skipped], ["frozen"])
            self.assertEqual(b._load_account_daily()["account"]["2026-12-06"], {"sent": 1, "failed": 1})

            clock.now.return_value = noon + timedelta(days=1)
            await b.delete_idle_sessions({}, self.pool)
            self.assertTrue(self.session.is_file())
            await b.record_account_day(self.name, failed=1)
            await b.delete_idle_sessions({}, self.pool)
            self.assertTrue(self.session.is_file())

            clock.now.return_value = noon + timedelta(days=2)
            await b.delete_idle_sessions({}, self.pool)
            self.assertFalse(self.session.exists())
            self.assertTrue((self.bin / self.session.name).is_file())

    async def test_successful_durova_lookup_allows_premium_check_without_app_config(self):
        self.client.resolve_username_error = None
        self.client.freeze_error = ConnectionError("configuration unavailable")
        self.client.premium = False

        skipped = await self.broadcast.sync_pool({}, self.pool)

        self.assertTrue(self.target.is_file())
        self.assertEqual([row["status"] for row in skipped], ["no_premium"])

    async def test_disconnects_frozen_session_before_premium_check(self):
        await self.broadcast.sync_pool({}, self.pool)
        self.client.frozen = True
        self.client.premium = None
        journal = self.session.with_name(self.session.name + "-journal")
        journal.write_bytes(b"test sidecar")

        skipped = await self.broadcast.sync_pool({}, self.pool)

        self.assertFalse(self.pool)
        self.assertFalse(self.client.connected)
        self.assertTrue(self.session.is_file())
        self.assertTrue(journal.is_file())
        self.assertFalse(self.target.exists())
        self.assertEqual([row["status"] for row in skipped], ["frozen"])
        self.assertEqual(self.alerts.await_args.args[1], [])

    async def test_records_frozen_session_on_first_connection(self):
        b = self.broadcast
        self.locks.close()
        self.pool.clear()
        self.make_sqlite_session()
        self.client.frozen = True
        self.client.connected = False
        device = dict.fromkeys(("device_model", "system_version", "app_version", "lang_code"), "test")
        with patch.object(b, "TelegramClient", return_value=self.client), patch.object(
            b, "get_device_profile", new=AsyncMock(return_value=device),
        ):
            skipped = await b.sync_pool({"api_id": 1, "api_hash": "test"}, self.pool)

        self.assertFalse(self.pool)
        self.assertTrue(self.session.is_file())
        self.assertEqual([row["status"] for row in skipped], ["frozen"])
        today = date.today().isoformat()
        self.assertEqual(b._load_account_daily()["account"][today], {"sent": 0, "failed": 1})

    async def test_keeps_session_when_profile_returns_frozen_error(self):
        self.client.profile_error = FrozenMethodInvalidError(request=None)

        skipped = await self.broadcast.sync_pool({}, self.pool)

        self.assertTrue(self.session.is_file())
        self.assertEqual([row["status"] for row in skipped], ["frozen"])

    async def test_leaves_file_when_recycle_bin_unavailable(self):
        b = self.broadcast
        yesterday = (date.today() - timedelta(days=1)).isoformat()
        history = {"account": {yesterday: {"sent": 0, "failed": 1}}}
        b.save_json_map(b.ACCOUNT_DAILY_PATH, history)
        with patch.object(b, "recycle_files", side_effect=OSError("bin unavailable")):
            await b.delete_idle_sessions({}, self.pool)

        self.assertFalse(self.pool)
        self.assertTrue(self.session.exists())
        self.assertEqual(b._load_account_daily(), history)

    def setup_invites(self, names):
        b = self.broadcast
        b.INVITEES_PATH.write_text(names, encoding="utf-8-sig")
        b.FRIENDS_PATH.write_text("@message_only", encoding="utf-8")
        self.group = Channel(id=8, title="Example", photo=ChatPhotoEmpty(), date=None, megagroup=True)
        client = AsyncMock(return_value=SimpleNamespace(missing_invitees=[]))
        client.is_connected = Mock(return_value=True)
        client.get_entity.side_effect = lambda name: self.group if name == "@examplegroup" else User(id=42)
        client.get_permissions.side_effect = UserNotParticipantError(None)
        self.pool[self.name]["client"] = client
        self.invite_cfg = dict(mode="invite", invite_group="https://t.me/ExampleGroup", quarantine_days=0,
                               delay_between_messages_seconds=[0, 0])
        return client

    def invite_report(self):
        path = self.broadcast.REPORTS_DIR / "latest.json"
        return json.loads(path.read_text(encoding="utf-8"))["invitations"]

    async def test_invites_isolate_messages_deduplicate_and_restore_after_restart(self):
        b = self.broadcast
        client = self.setup_invites("Alice\n@ALICE\n# test\n\n@another_alias")
        with patch.multiple(b, run_account=AsyncMock(), run_account_activity=AsyncMock()):
            await b.run_cycle(self.invite_cfg, self.pool, [])
            b.run_account.assert_not_awaited()
            b.run_account_activity.assert_not_awaited()
        client.send_message.assert_not_awaited()
        client.assert_awaited_once()
        request = client.await_args.args[0]
        self.assertIsInstance(request, InviteToChannelRequest)
        self.assertEqual(request.users[0].id, 42)
        self.assertEqual(self.invite_report()["total"], 2)
        self.assertEqual(self.invite_report()["invited"], 1)
        self.assertEqual(self.invite_report()["remaining"], 0)
        self.assertFalse(b.SENT_PATH.exists())
        self.assertFalse(b.INVALID_PATH.exists())
        self.assertFalse(b.STATE_PATH.exists())
        b.INVITATIONS_PATH.write_bytes(b"broken")
        with patch.multiple(b, alert=AsyncMock(), resolve_alert=AsyncMock()):
            self.assertTrue(await b.maintain_backups())
        await b.run_cycle(self.invite_cfg, self.pool, [])
        client.assert_awaited_once()
        self.assertEqual(self.invite_report()["invited"], 0)
        self.group = Chat(id=8, title="Basic", photo=ChatPhotoEmpty(), participants_count=1, date=None, version=1)
        await b.run_cycle(self.invite_cfg, self.pool, [])
        self.assertEqual(client.await_count, 2)
        self.assertIsInstance(client.await_args.args[0], AddChatUserRequest)
        self.assertEqual(client.await_args.args[0].fwd_limit, 0)

    async def test_invite_history_damage_blocks_only_invite_mode(self):
        b = self.broadcast
        b.INVITATIONS_PATH.write_bytes(b"broken")
        with patch.multiple(b, alert=AsyncMock(), resolve_alert=AsyncMock()):
            self.assertTrue(await b.maintain_backups())
            self.assertFalse(await b.maintain_backups(invite_mode=True))

    async def test_invite_limit_and_non_success_results(self):
        b = self.broadcast
        client = self.setup_invites("nonexistent\nmember\nprivateuser\nmissing\nnextperson")
        client.get_entity.side_effect = [self.group, ValueError(), User(id=1), User(id=2), User(id=3)]
        client.get_permissions.side_effect = [
            SimpleNamespace(has_left=False, is_banned=False), UserNotParticipantError(None), UserNotParticipantError(None),
        ]
        client.side_effect = [UserPrivacyRestrictedError(None), SimpleNamespace(missing_invitees=[object()])]
        self.invite_cfg["invite_limit_per_day"] = 4
        await b.run_cycle(self.invite_cfg, self.pool, [])
        self.assertEqual(client.await_count, 2)
        self.assertEqual(self.invite_report()["already_member"], 1)
        self.assertEqual(self.invite_report()["invited"], 0)
        self.assertEqual(self.invite_report()["skipped"], 3)
        self.assertEqual(self.invite_report()["remaining"], 1)
        await b.run_cycle(self.invite_cfg, self.pool, [])
        self.assertEqual(client.get_entity.await_count, 5)
        self.assertEqual(self.invite_report()["invited_today"], 0)

    async def test_invite_private_group_shared_queue_and_day_limit_per_account(self):
        b = self.broadcast
        first = self.setup_invites("Alice\nBobby\nCarol")
        second = AsyncMock(return_value=SimpleNamespace(missing_invitees=[]))
        second.is_connected = Mock(return_value=True)
        second.get_permissions.side_effect = UserNotParticipantError(None)
        private = "https://t.me/+PrivateGroup"
        self.invite_cfg.update(invite_group=private, invite_limit_per_day=1)
        for client in (first, second):
            client.get_entity.side_effect = lambda name: self.group if name == private else User(id=ord(name[1]))
        self.pool["second"] = {"session_name": "second", "client": second, "proxy": None}
        await b.run_cycle(self.invite_cfg, self.pool, [])
        self.assertEqual(self.invite_report()["invited"], 2)
        self.assertEqual(self.invite_report()["remaining"], 1)
        await b.run_cycle(self.invite_cfg, self.pool, [])
        first.assert_awaited_once()
        second.assert_awaited_once()
        self.assertIsNone(self.invite_report()["remaining"])
        self.assertEqual(self.invite_report()["invited_today"], 2)

    async def test_invite_account_must_have_permission_and_finish_quarantine(self):
        b = self.broadcast
        client = self.setup_invites("Alice")
        await b.run_cycle({**self.invite_cfg, "quarantine_days": 2}, self.pool, [])
        client.get_entity.assert_not_awaited()
        client.side_effect = b.ChatWriteForbiddenError(None)
        await b.run_cycle(self.invite_cfg, self.pool, [])
        self.assertEqual(self.invite_report()["remaining"], 1)
        self.assertFalse(b.load_json_map(b.INVITATIONS_PATH))
        self.assertEqual(self.invite_report()["errors"], 1)
        client.side_effect = None
        await b.run_cycle(self.invite_cfg, self.pool, [])
        self.assertEqual(self.invite_report()["invited"], 1)

    async def test_invite_flood_pauses_and_keeps_unprocessed_recipient(self):
        b = self.broadcast
        client = self.setup_invites("@example_target")
        client.side_effect = FloodWaitError(None, capture=120)
        await b.run_cycle(self.invite_cfg, self.pool, [])
        self.assertEqual(b._active_send_pauses()["account"]["reason"], "flood_wait")
        self.assertFalse(b.load_json_map(b.INVITATIONS_PATH))
        await b.run_cycle(self.invite_cfg, self.pool, [])
        client.assert_awaited_once()

    async def test_invite_timeout_is_not_retried_or_counted_as_success(self):
        b = self.broadcast
        client = self.setup_invites("@example_target")
        client.side_effect = TimeoutError()
        await b.run_cycle(self.invite_cfg, self.pool, [])
        self.assertEqual(self.invite_report()["errors"], 1)
        history = b.load_json_map(b.INVITATIONS_PATH)
        self.assertEqual(list(history.values())[0]["status"], "unknown")
        await b.run_cycle(self.invite_cfg, self.pool, [])
        self.assertEqual(self.invite_report()["invited_today"], 0)
        client.assert_awaited_once()

    async def test_invalid_mode_group_or_empty_list_never_starts_broadcast(self):
        b = self.broadcast
        client = self.setup_invites("@example_target")
        with patch.object(b, "run_account", new=AsyncMock()) as send:
            for cfg in ({"mode": "typo"}, {"mode": "invite"}, {**self.invite_cfg, "invite_limit_per_day": -1}):
                with self.assertRaises(ValueError):
                    await b.run_cycle(cfg, self.pool, [])
            self.group.broadcast = True
            await b.run_cycle(self.invite_cfg, self.pool, [])
            self.assertEqual(self.invite_report()["errors"], 1)
            b.INVITEES_PATH.unlink()
            await b.run_cycle(self.invite_cfg, self.pool, [])
            self.assertEqual(self.invite_report()["total"], 0)
            send.assert_not_awaited()
        client.assert_not_awaited()

    async def test_disconnects_frozen_session_during_sending_and_keeps_file(self):
        b = self.broadcast
        b.FRIENDS_PATH.write_text("@example_target", encoding="utf-8")
        frozen = {
            "session_name": self.name,
            "status": "frozen",
            "sent_this_run": 0,
            "errors": 1,
            "peer_flood_events": 0,
        }
        with patch.object(b, "run_account", new=AsyncMock(return_value=frozen)), patch.multiple(
            b, alert=AsyncMock(), resolve_alert=AsyncMock(),
        ):
            await b.run_cycle({}, self.pool, [])

        self.assertFalse(self.pool)
        self.assertFalse(self.client.connected)
        self.assertTrue(self.session.is_file())
        report = json.loads((b.REPORTS_DIR / "latest.json").read_text(encoding="utf-8"))
        self.assertEqual(report["accounts_connected"], 0)
        self.assertEqual(report["accounts_restricted"], 1)

    async def test_first_peer_flood_pauses_even_after_success_and_skips_next_cycle(self):
        b = self.broadcast
        cfg = {
            "message": "test", "quarantine_days": 0, "max_consecutive_peer_flood": 10,
            "no_send_pause_hours": 12, "delay_between_messages_seconds": [0, 0],
            "wait_after_error_seconds": 0,
        }
        self.client.send_message = AsyncMock(side_effect=[None, PeerFloodError(request=None), None])
        start = datetime.now().replace(microsecond=0)
        with patch.object(b, "notify_error_bot", new=AsyncMock()) as notify:
            stats = await b.run_account(cfg, self.name, self.client, ["@one", "@two", "@three"], None)

        self.assertEqual(self.client.send_message.await_count, 2)
        notify.assert_awaited_once()
        self.assertEqual(stats["status"], "peer_flood")
        self.assertEqual(stats["sent_this_run"], 1)
        self.assertEqual(stats["errors"], 1)
        self.assertEqual(stats["peer_flood_events"], 1)
        self.assertNotIn("account", b.load_json_map(b.INFLIGHT_PATH))
        pause = b._active_send_pauses()["account"]
        self.assertEqual(pause["reason"], "peer_flood")
        self.assertGreaterEqual(b._pause_until(pause), start + timedelta(hours=12))
        self.assertLessEqual(b._pause_until(pause), datetime.now() + timedelta(hours=12))
        self.assertIsNone(b.no_send_paused_until("other"))

        b.FRIENDS_PATH.write_text("@example_target", encoding="utf-8")
        with patch.multiple(b, run_account=AsyncMock(), alert=AsyncMock(), resolve_alert=AsyncMock()):
            await b.run_cycle(cfg, self.pool, [])
            b.run_account.assert_not_awaited()
        report = json.loads((b.REPORTS_DIR / "latest.json").read_text(encoding="utf-8"))
        self.assertEqual(report["accounts_restricted"], 1)
        self.assertTrue(self.client.is_connected())

    async def test_peer_flood_on_first_attempt_takes_priority_over_generic_failure_limit(self):
        b = self.broadcast
        cfg = {"message": "test", "quarantine_days": 0, "max_consecutive_failures": 1}
        self.client.send_message = AsyncMock(side_effect=PeerFloodError(request=None))

        async def check_pause(*args):
            self.assertEqual(b._active_send_pauses()["account"]["reason"], "peer_flood")

        with patch.object(b, "notify_error_bot", side_effect=check_pause) as notify:
            stats = await b.run_account(cfg, self.name, self.client, ["@one", "@two"], None)

        notify.assert_awaited_once()
        self.client.send_message.assert_awaited_once()
        self.assertEqual(stats["status"], "peer_flood")
        self.assertEqual(stats["sent_this_run"], 0)
        self.assertEqual(b._load_account_daily()["account"][date.today().isoformat()]["failed"], 1)

    async def test_dialog_continues_across_cycles_without_recipients(self):
        b = self.broadcast
        cfg = {"quarantine_days": 0, "account_activity": {"enabled": True, "dialogs": [["first", "second"]]}}
        self.pool[self.name]["me"] = User(id=1)
        other = ConnectedAccount()
        self.pool["other"] = {"session_name": "other", "client": other, "proxy": None,
                              "me": User(id=2, username="example")}
        for client in (self.client, other):
            client.get_input_entity = AsyncMock(side_effect=lambda peer: InputPeerUser(peer.user_id, 123))
            client.send_message = AsyncMock()
        with patch.object(b, "alert", new=AsyncMock()):
            await b.run_cycle(cfg, self.pool, [])
            self.client.send_message.assert_awaited_once_with(
                InputPeerUser(2, 123), "first", parse_mode=None, link_preview=False,
            )
            other.send_message.assert_not_awaited()
            await b.run_cycle(cfg, self.pool, [])
            report = b.load_json_map(b.REPORTS_DIR / "latest.json")
            self.assertEqual(report["account_activity"]["messages"], 1)
            self.assertEqual(report["recipients_sent_this_run"], 0)
            await b.run_cycle(cfg, self.pool, [])
        self.client.send_message.assert_awaited_once()
        other.send_message.assert_awaited_once_with(
            InputPeerUser(1, 123), "second", parse_mode=None, link_preview=False,
        )
        self.assertFalse(b.SENT_PATH.exists())
        self.assertFalse(b.ACCOUNT_DAILY_PATH.exists())
        self.assertNotIn("second", b.ACTIVITY_PATH.read_text(encoding="utf-8"))

    async def test_internal_messages_skip_autoreply_and_report(self):
        b = self.broadcast
        self.pool[self.name]["me"] = User(id=1)
        cfg = {"account_activity": {"enabled": True, "dialogs": [["first", "second"]]},
               "autoreply_text": "hello"}
        event = SimpleNamespace(is_private=True, out=False, client=self.client, text="first", raw_text="first",
                                get_sender=AsyncMock(return_value=User(id=1)))
        handler = b.make_autoreply_handler("other", self.pool)
        with patch.object(b, "load_config", return_value=cfg), patch.object(
            b, "notify_report_group", new=AsyncMock(),
        ) as notify, patch.object(b, "_load_autoreplied", return_value={}) as history:
            await handler(event)
            notify.assert_not_awaited()
            history.assert_not_called()
            cfg["autoreply_enabled"] = False
            event.raw_text = "manual message"
            await handler(event)
            notify.assert_awaited_once()
            event.get_sender.return_value = User(id=99)
            event.raw_text = "first"
            await handler(event)
            self.assertEqual(notify.await_count, 2)

    async def test_channel_activity_respects_quarantine_hours_and_pause(self):
        b = self.broadcast
        self.pool[self.name]["me"] = User(id=1)
        self.client.get_entity = AsyncMock()
        cfg = {"account_activity": {"channels": ["@example"], "read_channels": True}}
        self.assertIsNone(await b.run_account_activity(cfg, self.pool, []))
        self.assertFalse(b.ACTIVITY_PATH.exists())
        cfg["account_activity"]["enabled"] = True
        await b.run_account_activity(cfg, self.pool, [])
        cfg.update(quarantine_days=0, new_account_active_hours=[0, 0])
        await b.run_account_activity(cfg, self.pool, [])
        del cfg["new_account_active_hours"]
        await b.set_no_send_pause(self.name, 1)
        await b.run_account_activity(cfg, self.pool, [])
        self.client.get_entity.assert_not_awaited()

    async def test_frozen_during_activity_is_disconnected_before_broadcast(self):
        b = self.broadcast
        self.pool[self.name]["me"] = User(id=1)
        self.client.get_entity = AsyncMock(side_effect=FrozenMethodInvalidError(request=None))
        cfg = {"quarantine_days": 0,
               "account_activity": {"enabled": True, "channels": ["@example"], "read_channels": True}}
        b.FRIENDS_PATH.write_text("@example_target", encoding="utf-8")
        with patch.object(b, "run_account", new=AsyncMock()) as run:
            await b.run_cycle(cfg, self.pool, [])
            run.assert_not_awaited()
        self.assertFalse(self.pool)
        self.assertFalse(self.client.is_connected())
        self.assertTrue(self.session.exists())
        report = b.load_json_map(b.REPORTS_DIR / "latest.json")
        self.assertEqual(report["account_activity"]["errors"], 1)
        self.assertEqual(report["accounts"][0]["status"], "frozen")

    async def test_channel_flood_pauses_broadcast_in_same_cycle(self):
        b = self.broadcast
        self.pool[self.name]["me"] = User(id=1)
        self.client.get_entity = AsyncMock(side_effect=FloodWaitError(request=None, capture=120))
        cfg = {"quarantine_days": 0,
               "account_activity": {"enabled": True, "channels": ["@example"], "read_channels": True}}
        b.FRIENDS_PATH.write_text("@example_target", encoding="utf-8")
        with patch.multiple(b, run_account=AsyncMock(), alert=AsyncMock(), resolve_alert=AsyncMock()):
            await b.run_cycle(cfg, self.pool, [])
            b.run_account.assert_not_awaited()
        self.assertEqual(b._active_send_pauses()["account"]["reason"], "flood_wait")
        report = b.load_json_map(b.REPORTS_DIR / "latest.json")
        self.assertEqual(report["account_activity"]["errors"], 1)
        self.assertEqual(report["accounts_restricted"], 1)

    async def test_report_is_written_when_all_accounts_are_paused(self):
        b = self.broadcast
        b.FRIENDS_PATH.write_text("@example_target", encoding="utf-8")
        until = (datetime.now() + timedelta(hours=1)).isoformat()
        b.save_json_map(b.NO_SEND_PAUSE_PATH, {"account": until})

        with patch.multiple(b, alert=AsyncMock(), resolve_alert=AsyncMock()):
            await b.run_cycle({}, self.pool, [])
            self.assertEqual(b.alert.await_args.kwargs["key"], "all_paused")
            self.assertIn("Все 1", b.alert.await_args.args[0])

        report = json.loads((b.REPORTS_DIR / "latest.json").read_text(encoding="utf-8"))
        self.assertEqual(report["accounts_connected"], 1)
        self.assertEqual(report["accounts_sending"], 0)
        self.assertEqual(report["accounts_restricted"], 0)
        self.assertEqual(report["accounts"][0]["status"], "no_send_pause")

    async def test_report_separates_connections_sends_and_telegram_restrictions(self):
        b = self.broadcast
        b.FRIENDS_PATH.write_text("@example_target", encoding="utf-8")
        self.pool["restricted"] = {"session_name": "restricted", "client": ConnectedAccount(), "proxy": None}
        self.pool["offline"] = {"session_name": "offline", "client": ConnectedAccount(), "proxy": None}
        self.pool["offline"]["client"].connected = False
        await b.set_no_send_pause("restricted", 1, reason="flood_wait")
        await b.set_no_send_pause("offline", 1)

        sent = {
            "session_name": self.name,
            "status": "peer_flood",
            "sent_this_run": 2,
            "errors": 1,
            "peer_flood_events": 1,
        }
        with patch.multiple(b, run_account=AsyncMock(return_value=sent), alert=AsyncMock(), resolve_alert=AsyncMock()):
            await b.run_cycle({}, self.pool, [])
            report_path = b.REPORTS_DIR / "latest.json"
            report = json.loads(report_path.read_text(encoding="utf-8"))
            self.assertEqual(
                [report["accounts_connected"], report["accounts_sending"], report["accounts_restricted"]],
                [2, 1, 1],
            )

            b.FRIENDS_PATH.write_text("", encoding="utf-8")
            await b.run_cycle({}, self.pool, [])
            report = json.loads(report_path.read_text(encoding="utf-8"))
            self.assertEqual(report["accounts_total"], 3)
            self.assertEqual(
                [report["accounts_connected"], report["accounts_sending"], report["accounts_restricted"]],
                [2, 0, 1],
            )

    async def test_retries_premium_check_after_connection_error(self):
        self.client.premium = False
        self.client.freeze_error = ConnectionError("temporary failure")

        await self.broadcast.sync_pool({}, self.pool)

        self.assertIn(self.name, self.pool)
        self.assertTrue(self.session.exists())
        self.client.freeze_error = None
        await self.broadcast.sync_pool({}, self.pool)
        self.assertTrue(self.target.exists())

    async def test_partial_recycle_leaves_session_discoverable(self):
        b = self.broadcast
        yesterday = (date.today() - timedelta(days=1)).isoformat()
        b.save_json_map(b.ACCOUNT_DAILY_PATH, {"account": {yesterday: {"sent": 0, "failed": 1}}})
        journal = self.session.with_name(self.session.name + "-journal")
        journal.write_bytes(b"test sidecar")

        def recycle_one_file(paths):
            self.recycle(paths[:1])
            raise OSError("partial success")

        with patch.object(b, "recycle_files", side_effect=recycle_one_file):
            await b.delete_idle_sessions({}, self.pool)

        self.assertTrue(self.session.exists())
        self.assertFalse(journal.exists())
        self.assertEqual(self.broadcast.discover_accounts(), [self.name])

    async def test_idle_cleanup_recycles_sessions_with_historical_failures(self):
        b = self.broadcast
        yesterday = (date.today() - timedelta(days=1)).isoformat()
        b.save_json_map(b.ACCOUNT_DAILY_PATH, {"account": {yesterday: {"sent": 0, "failed": 1}}})
        with patch.object(b, "alert", new=AsyncMock()):
            await b.delete_idle_sessions({}, self.pool)

        self.assertFalse(self.session.exists())
        self.assertTrue((self.bin / self.session.name).exists())
        self.assertEqual(b._load_account_daily(), {})

    async def test_reports_failure_and_keeps_session_if_move_fails(self):
        self.client.premium = False
        self.target.parent.write_text("blocks directory creation", encoding="utf-8")

        skipped = await self.broadcast.sync_pool({}, self.pool)

        self.assertFalse(self.pool)
        self.assertTrue(self.session.exists())
        self.assertEqual(len(skipped), 1)
        self.assertEqual(skipped[0]["status"], "no_premium")
        self.assertEqual(self.alerts.await_args.args[2], [])
        self.assertEqual(self.alerts.await_args.args[3][0][0], self.name)

