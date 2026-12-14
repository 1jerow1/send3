import json
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

from telethon.errors import InviteRequestSentError
from telethon.tl.functions.channels import JoinChannelRequest
from telethon.tl.functions.messages import CheckChatInviteRequest, ImportChatInviteRequest, SendReactionRequest
from telethon.tl.types import (
    Channel, ChatInviteAlready, ChatPhotoEmpty, InputPeerUser, Message, PeerChannel, User,
)

from account_activity import Settings, plan_dialogs, send_line, visit_channel


def channel(left=False):
    return Channel(id=8, title="Example", photo=ChatPhotoEmpty(), date=None, broadcast=True, left=left)


class ActivityTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.stats = dict(messages=0, requests=0, joined=0, read=0, reactions=0, errors=0)
        self.state = {}
        self.client = AsyncMock()
        self.client.get_entity.return_value = channel()
        self.post = Message(id=15, peer_id=PeerChannel(8), post=True, message="test")
        self.client.get_messages.return_value = [self.post]
        self.settings = Settings.parse({
            "channels": ["@example", "https://t.me/EXAMPLE/"],
            "join_channels": True, "read_channels": True, "reactions": ["👍"],
        })

    async def visit(self):
        await visit_channel(self.client, self.settings, self.state, self.stats)

    def test_bad_config(self):
        for raw in ({"channels": "@example"}, {"channels": ["t.me/example/15"]},
                    {"dialogs": [["only one"]]}, {"join_channels": "false"}, {"reactions": [1]}):
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                Settings.parse(raw)

    def test_pairs_with_odd_count_missing_partner_and_new_day(self):
        accounts = {n: {"me": User(id=n)} for n in range(1, 6)}
        dialogs = [["one", "two"]]
        turns = plan_dialogs(self.state, accounts, dialogs, "today")
        self.assertEqual(len(turns), 2)
        participants = [uid for pair in self.state["pairs"] for uid in pair["ids"]]
        self.assertEqual(len(set(participants)), 4)
        partner = next(iter(turns.values()))[1]
        del accounts[partner.id]
        self.assertEqual(len(plan_dialogs(self.state, accounts, dialogs, "today")), 1)
        self.assertFalse(plan_dialogs(self.state, accounts, [["new", "text"]], "today"))
        self.assertEqual(len(plan_dialogs(self.state, accounts, dialogs, "tomorrow")), 2)

    async def test_changed_username_cannot_redirect_message(self):
        self.client.get_input_entity.side_effect = [ValueError(), InputPeerUser(99, 123)]
        with self.assertRaisesRegex(ValueError, "Telegram ID"):
            await send_line(self.client, ({"step": 0}, User(id=3, username="test"), "hi"), Mock())
        self.client.send_message.assert_not_awaited()

    async def test_unknown_delivery_is_not_repeated(self):
        accounts = {n: {"me": User(id=n)} for n in (1, 2)}
        dialogs = [["hi", "bye"]]
        turn = next(iter(plan_dialogs(self.state, accounts, dialogs, "today").values()))
        self.client.get_input_entity.return_value = InputPeerUser(turn[1].id, 123)
        self.client.send_message.side_effect = TimeoutError()
        snapshots = []
        with self.assertRaises(TimeoutError):
            await send_line(self.client, turn, lambda: snapshots.append(json.dumps(self.state)))
        self.assertFalse(plan_dialogs(json.loads(snapshots[-1]), accounts, dialogs, "today"))

    async def test_join_read_and_react_only_once_per_post(self):
        self.client.get_entity.side_effect = [channel(True), channel(), channel()]
        self.assertEqual(self.settings.channels, ["@example"])
        await self.visit()
        await self.visit()
        self.assertEqual(self.client.await_count, 2)
        self.assertIsInstance(self.client.await_args_list[0].args[0], JoinChannelRequest)
        reaction = self.client.await_args_list[1].args[0]
        self.assertIsInstance(reaction, SendReactionRequest)
        self.assertEqual((reaction.msg_id, reaction.reaction[0].emoticon), (15, "👍"))
        self.client.send_read_acknowledge.assert_awaited_once()
        self.assertEqual(self.client.send_read_acknowledge.await_args.kwargs["max_id"], 15)
        self.post.id = 16
        await self.visit()
        self.assertEqual((self.stats["joined"], self.stats["read"], self.stats["reactions"]), (1, 2, 2))

    async def test_never_replace_existing_reaction(self):
        self.post.reactions = SimpleNamespace(results=[SimpleNamespace(chosen_order=0)])
        await self.visit()
        self.client.assert_not_awaited()
        self.assertEqual(self.stats["read"], 1)

    async def test_skip_group_and_advance_to_next_channel(self):
        group = channel(True)
        group.broadcast = False
        group.megagroup = True
        self.settings.channels.append("@second")
        self.client.get_entity.side_effect = [group, channel()]
        with self.assertRaises(ValueError):
            await self.visit()
        self.client.assert_not_awaited()
        await self.visit()
        self.client.get_entity.assert_awaited_with("@second")
        self.assertEqual(self.stats["read"], 1)

    async def test_read_only_and_reaction_only(self):
        self.settings = Settings.parse({"channels": ["example"], "read_channels": True})
        self.client.get_entity.side_effect = [channel(True), channel(), channel()]
        await self.visit()
        self.client.get_messages.assert_not_awaited()
        await self.visit()
        self.client.assert_not_awaited()
        self.settings = Settings.parse({"channels": ["example"], "reactions": ["👍"]})
        await self.visit()
        self.assertEqual((self.stats["read"], self.stats["reactions"]), (1, 1))
        self.client.send_read_acknowledge.assert_awaited_once()

    async def test_join_only_and_manual_leave(self):
        self.settings = Settings.parse({"channels": ["@example"], "join_channels": True})
        self.client.get_entity.side_effect = [channel(True), channel(), channel(True)]
        for _ in range(3):
            await self.visit()
        self.client.assert_awaited_once()
        self.client.get_messages.assert_not_awaited()
        self.assertEqual(self.stats["joined"], 1)

    async def test_paid_or_group_invite_is_not_accepted(self):
        self.settings.channels = ["+private"]
        self.client.side_effect = [SimpleNamespace(broadcast=True, subscription_pricing=object()),
                                   SimpleNamespace(broadcast=False)]
        await self.visit()
        await self.visit()
        self.assertEqual(self.client.await_count, 2)
        for call in self.client.await_args_list:
            self.assertIsInstance(call.args[0], CheckChatInviteRequest)
        self.client.get_messages.assert_not_awaited()

    async def test_private_request_waits_for_approval(self):
        self.settings.channels = Settings.parse({"channels": ["https://t.me/+Ab_c-3"]}).channels
        invite = SimpleNamespace(broadcast=True)
        self.client.side_effect = [invite, InviteRequestSentError(request=None), invite,
                                   ChatInviteAlready(channel()), None]
        await self.visit()
        await self.visit()
        self.client.get_messages.assert_not_awaited()
        self.assertEqual(self.stats["requests"], 1)
        self.assertIsInstance(self.client.await_args_list[0].args[0], CheckChatInviteRequest)
        self.assertIsInstance(self.client.await_args_list[1].args[0], ImportChatInviteRequest)
        self.assertEqual(self.client.await_args_list[1].args[0].hash, "Ab_c-3")
        await self.visit()
        self.assertEqual(self.stats["read"], 1)
        self.assertNotIn("Ab_c-3", json.dumps(self.state))
