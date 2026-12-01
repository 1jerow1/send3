import logging
import unittest
from contextlib import ExitStack
from datetime import datetime, timedelta
from unittest.mock import patch

with patch('logging.handlers.TimedRotatingFileHandler', return_value=logging.NullHandler()):
    import control_bot as bot


def proxy_row(index, *, client='customer', renewable=True):
    address = f'192.0.2.{index}'
    end = datetime.now().replace(microsecond=0) + timedelta(hours=5, minutes=index)
    return {
        'client': client, 'proxy': {'addr': address, 'port': 1080},
        'key': f'{address}:1080', 'accounts': 1, 'api_key': 'test-key',
        'entry': {'id': index}, 'date_end': end, 'date_end_raw': end.isoformat(),
        'renewable': renewable,
    }


class ProxyRenewalTests(unittest.TestCase):
    def setUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        self.rows = [proxy_row(index) for index in range(1, 13)]
        for name, value in {
            'read_json': {}, 'safe_balance': 10.0, 'is_admin': True,
            'load_bot_config': {}, 'send_alert_sync': True, 'get_entries': [],
            'api_key_by_ref': 'test-key', 'renew_proxyline_proxies': {},
        }.items():
            setattr(self, name, stack.enter_context(patch.object(bot, name, return_value=value)))
        for name in ('write_json', 'send', 'edit', 'answer_callback'):
            setattr(self, name, stack.enter_context(patch.object(bot, name)))
        self.collect_rows = stack.enter_context(patch.object(bot, 'collect_rows', return_value=(self.rows, {})))
        stack.enter_context(patch.object(bot.time, 'sleep'))
        stack.enter_context(patch.object(bot, 'state', bot.State(), create=True))

    @staticmethod
    def button(buttons, label):
        return next(button['callback_data'] for row in buttons for button in row if label in button['text'])

    def click(self, data):
        bot.handle_callback({'id': 'callback', 'data': data, 'from': {'id': 42},
                             'message': {'chat': {'id': 42, 'type': 'private'}, 'message_id': 7}})

    def test_selects_one_address_on_later_page_and_confirms_once(self):
        _, buttons = bot.proxies_view()
        picker = self.button(buttons, 'Выбрать адрес')
        self.click(picker)
        self.click(self.button(self.send.call_args.args[2], 'Вперёд'))
        self.click(self.button(self.edit.call_args.args[3], '192.0.2.12:1080'))
        _, period_text, periods = self.send.call_args.args
        self.assertIn('192.0.2.12:1080', period_text)
        self.assertNotIn('192.0.2.1:1080', period_text)
        self.click(self.button(periods, '5 дн.'))
        _, _, confirm_text, confirm_buttons = self.edit.call_args.args
        self.assertIn('192.0.2.12:1080', confirm_text)
        self.assertNotIn('192.0.2.1:1080', confirm_text)
        self.renew_proxyline_proxies.assert_not_called()
        confirm = self.button(confirm_buttons, 'Да, продлить')
        self.click(confirm)
        self.click(confirm)
        self.renew_proxyline_proxies.assert_called_once_with('test-key', [12], 5)

    def test_alert_allows_one_address_and_keeps_bulk_renewal(self):
        self.collect_rows.return_value = (self.rows[:2], {})
        bot.check_expiry()
        _, buttons = self.send_alert_sync.call_args.args
        self.click(self.button(buttons, 'Выбрать адрес'))
        self.click(self.button(self.send.call_args.args[2], '192.0.2.2:1080'))
        self.click(self.button(self.send.call_args.args[2], '5 дн.'))
        self.click(self.button(self.edit.call_args.args[3], 'Да, продлить'))
        self.renew_proxyline_proxies.assert_called_once_with('test-key', [2], 5)
        self.click(self.button(buttons, 'Все на 30 дней'))
        self.click(self.button(self.send.call_args.args[2], 'Да, продлить'))
        self.renew_proxyline_proxies.assert_called_with('test-key', [1, 2], 30)

    def test_picker_does_not_offer_read_only_or_unmatched_addresses(self):
        unmatched = {**proxy_row(3), 'entry': None}
        self.collect_rows.return_value = ([self.rows[0], proxy_row(2, client='external', renewable=False),
                                           unmatched], {})
        _, buttons = bot.proxies_view()
        self.click(self.button(buttons, 'Выбрать адрес'))
        _, _, picker_buttons = self.send.call_args.args
        self.assertEqual(len(picker_buttons), 1)
        self.assertIn('192.0.2.1:1080', picker_buttons[0][0]['text'])
        invalid_selection = picker_buttons[0][0]['callback_data'].rsplit(':', 1)[0] + ':1'
        self.send.reset_mock()
        self.click(invalid_selection)
        self.send.assert_not_called()
        self.assertTrue(self.answer_callback.call_args.kwargs['alert'])


if __name__ == '__main__':
    unittest.main()
