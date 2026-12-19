import io
import logging
import tempfile
import unittest
from contextlib import ExitStack
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError, URLError

with patch('logging.handlers.TimedRotatingFileHandler', return_value=logging.NullHandler()):
    import control_bot as bot


class AutosenderStatusTests(unittest.TestCase):
    def setUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        self.root = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        self.profile = self.root / 'clients' / 'demo'
        self.profile.mkdir(parents=True)
        (self.profile / 'settings.json').touch()
        (self.root / 'clients' / 'unused').mkdir()
        self.running = {self.root: True, self.profile: True}
        stack.enter_context(patch.object(bot, 'AUTOSENDER_DIR', self.root))
        self.probe = stack.enter_context(patch.object(bot, 'autosender_running', side_effect=self.running.__getitem__))
        self.alert = stack.enter_context(patch.object(bot, 'send_alert_sync', return_value=True))
        stack.enter_context(patch.object(bot, 'STATE_PATH', self.root / 'state.json'))
        stack.enter_context(patch.object(bot, 'state', bot.State(), create=True))

    def test_status_shows_process_and_daily_counts_per_configured_profile(self):
        today = '2026-12-01'
        for directory in (self.root, self.profile):
            (directory / 'sessions').mkdir()
            (directory / 'sessions' / 'account.session').touch()
            (directory / 'send_logs').mkdir()
        (self.profile / 'sessions' / 'account_Conflict.session').touch()
        (self.root / 'send_logs' / f'account_{today}.txt').write_text('sent\n', encoding='utf-8')
        (self.profile / 'send_logs' / f'account_{today}.txt').write_text('sent\n\nsent\n', encoding='utf-8')
        (self.profile / 'send_logs' / 'account_2026-11-30.txt').write_text('sent\n', encoding='utf-8')
        self.running[self.profile] = False

        status = '\n'.join(bot.autosender_status(today))

        self.assertIn('🟢 <b>autosenderNoPrem</b>', status)
        self.assertIn('🔴 <b>autosenderNoPrem / demo</b>', status)
        self.assertIn('сессий: 1 · отправляли сегодня: 1 · отправлено сегодня: 1', status)
        self.assertIn('сессий: 1 · отправляли сегодня: 1 · отправлено сегодня: 2', status)
        self.assertNotIn('unused', status)

    def test_migrates_main_status_and_alerts_only_for_changed_profile(self):
        bot.state.data['autosender_running'] = True
        bot.check_autosender()
        self.alert.assert_not_called()
        self.assertEqual(bot.State().data['autosender_running'], {'': True, 'demo': True})

        self.running[self.profile] = False
        bot.check_autosender()
        bot.check_autosender()
        self.alert.assert_called_once_with('<b>autosenderNoPrem / demo</b> – 🔴 остановился')

        self.running[self.profile] = True
        bot.check_autosender()
        self.assertEqual(self.alert.call_count, 2)
        self.alert.assert_called_with('<b>autosenderNoPrem / demo</b> – 🟢 снова запущен')

    def test_unavailable_profile_preserves_last_state_and_failed_delivery_is_retried(self):
        bot.state.data['autosender_running'] = {'': True, 'demo': True}
        self.running[self.profile] = None
        bot.check_autosender()
        self.alert.assert_not_called()

        self.running[self.profile] = False
        self.alert.side_effect = [False, True]
        bot.check_autosender()
        self.assertTrue(bot.state.data['autosender_running']['demo'])
        bot.check_autosender()
        self.assertFalse(bot.State().data['autosender_running']['demo'])
        self.assertEqual(self.alert.call_count, 2)

    def test_removed_profile_starts_with_new_baseline_if_configured_again(self):
        bot.check_autosender()
        settings = self.profile / 'settings.json'
        settings.unlink()
        bot.check_autosender()
        self.assertEqual(bot.State().data['autosender_running'], {'': True})

        settings.touch()
        self.running[self.profile] = False
        bot.check_autosender()
        self.alert.assert_not_called()
        self.assertFalse(bot.State().data['autosender_running']['demo'])

    def test_failed_state_write_is_retried_without_repeating_delivered_alert(self):
        bot.check_autosender()
        self.running[self.profile] = False
        with patch.object(bot, 'write_json', side_effect=PermissionError), self.assertRaises(PermissionError):
            bot.check_autosender()

        bot.check_autosender()
        self.alert.assert_called_once()
        self.assertFalse(bot.State().data['autosender_running']['demo'])

    def test_status_includes_standalone_send3_profile(self):
        (self.root / 'config.json').write_text('{}', encoding='utf-8')
        (self.root / 'sessions').mkdir()
        (self.root / 'sessions' / 'example.session').touch()
        (self.root / 'reports').mkdir()
        (self.root / 'reports' / 'latest.json').write_text(
            '{"run_at":"2026-11-30T00:00:00","accounts_working":1,"accounts_total":2}', encoding='utf-8',
        )
        with patch.object(bot, 'ROOT_DIR', self.root), patch.object(bot, 'iter_clients', return_value=[]), \
                patch.object(bot, '_pid_alive', return_value=True), patch.object(bot, 'autosender_status', return_value=[]):
            status = bot.status_view()
        self.assertIn('🟢 <b>send3 / основной</b>', status)
        self.assertIn('сессий: 1', status)
        self.assertIn('в последнем цикле работало 1/2', status)
        self.assertNotIn('Диалоги и каналы', status)

    def test_invite_status_shows_unknown_remaining_without_group_access(self):
        (self.profile / 'reports').mkdir()
        (self.profile / 'reports' / 'latest.json').write_text(
            '{"run_at":"2026-12-01T22:00:00","accounts_connected":2,"mode":"invite","accounts_inviting":1,'
            '"invitations":{"invited":2,"already_member":1,"skipped":3,"errors":1,"remaining":null}}',
            encoding='utf-8',
        )
        with patch.object(bot, 'ROOT_DIR', self.root), patch.object(
            bot, 'iter_clients', return_value=[('demo', self.profile, {})],
        ), patch.object(bot, 'autosender_status', return_value=[]):
            status = bot.status_view()
        self.assertIn('приглашали 1', status)
        self.assertIn('добавлено 2 · уже в группе 1 · пропущено 3 · ошибок 1 · осталось ?', status)

    def test_activity_in_status_is_separate_from_broadcast_counts(self):
        (self.profile / 'reports').mkdir()
        (self.profile / 'reports' / 'latest.json').write_text(
            '{"run_at":"2026-12-01T22:00:00","accounts_connected":4,"accounts_sending":0,'
            '"account_activity":{"messages":2,"read":3,"reactions":1,"joined":4,"requests":5,"errors":6}}',
            encoding='utf-8',
        )
        with patch.object(bot, 'ROOT_DIR', self.root), patch.object(
            bot, 'iter_clients', return_value=[('demo', self.profile, {})],
        ), patch.object(bot, 'autosender_status', return_value=[]):
            status = bot.status_view()

        self.assertIn('отправляли 0', status)
        self.assertIn('Диалоги и каналы за цикл – реплик 2 · прочтений 3 · реакций 1', status)
        self.assertIn('вступлений 4 · заявок 5 · ошибок 6', status)

    def test_status_shows_distinct_counters_from_latest_cycle(self):
        (self.profile / 'reports').mkdir()
        (self.profile / 'reports' / 'latest.json').write_text(
            '{"run_at":"2026-12-01T22:00:00","accounts_connected":4,"accounts_sending":0,"accounts_restricted":3}',
            encoding='utf-8',
        )
        with patch.object(bot, 'ROOT_DIR', self.root), patch.object(
            bot, 'iter_clients', return_value=[('demo', self.profile, {})],
        ), patch.object(bot, 'autosender_status', return_value=[]):
            status = bot.status_view()

        self.assertIn('01.12 22:00', status)
        self.assertIn('на связи 4 · отправляли 0 · ограничены Telegram 3', status)


class StatusDeliveryTests(unittest.TestCase):
    def call_status(self, command, *responses):
        with patch.object(bot, 'is_admin', return_value=True), patch.object(bot, 'register_chat'), \
                patch.object(bot, 'status_view', return_value='Status'), patch.object(bot.time, 'sleep'), \
                patch('urllib.request.urlopen', side_effect=responses) as urlopen:
            bot.handle_message({'from': {'id': 42}, 'chat': {'id': 42, 'type': 'private'}, 'text': command})
        return urlopen.call_count

    def test_status_command_and_button_retry_transient_network_failure(self):
        for command, error in (('/status', URLError(TimeoutError())), (bot.BTN_STATUS, ConnectionResetError())):
            with self.subTest(command=command):
                calls = self.call_status(command, error, io.BytesIO(b'{"ok": true, "result": {}}'))
                self.assertEqual(calls, 2)

    def test_status_retries_bad_gateway_reported_by_telegram(self):
        error = HTTPError('', 502, 'Bad Gateway', {}, io.BytesIO(b'{"ok": false, "description": "Bad Gateway"}'))
        calls = self.call_status('/status', error, io.BytesIO(b'{"ok": true, "result": {}}'))
        self.assertEqual(calls, 2)

    def test_status_does_not_retry_forbidden_response(self):
        error = HTTPError('', 403, 'Forbidden', {}, io.BytesIO(b'{"ok": false, "description": "Forbidden"}'))
        with self.assertRaisesRegex(bot.BotApiError, 'Forbidden'):
            self.call_status('/status', error)
