import asyncio
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

from telethon.tl import functions, types


CHAT_ID = -1000000000456
OWNER_ID = 321


class ReportTopicTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        from report_topics import ReportTopics

        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "topics.sqlite3"
        self.bridge = ReportTopics(self.path)
        self.chat = SimpleNamespace(id=456)
        self.peer = types.InputPeerChannel(456, 123)
        self.first = self.client(101)
        self.second = self.client(102)
        self.clients = {"first": self.first, "second": self.second}
        self.created_topics = []
        self.forwarded = []
        self.delivered = []

    def client(self, account_id):
        async def telegram(request):
            if isinstance(request, functions.messages.CreateForumTopicRequest):
                await asyncio.sleep(0)
                self.created_topics.append(request.title)
                update = types.UpdateMessageID(id=9 + len(self.created_topics), random_id=request.random_id)
            elif isinstance(request, functions.messages.ForwardMessagesRequest):
                self.forwarded.append((account_id, request.from_peer.user_id, request.top_msg_id))
                update = types.UpdateMessageID(id=99 + len(self.forwarded), random_id=request.random_id[0])
            else:
                raise AssertionError(type(request))
            return SimpleNamespace(updates=[update])

        async def send_message(peer, message, **kwargs):
            if isinstance(peer, types.PeerUser):
                self.delivered.append((account_id, peer.user_id, message.message))
            return SimpleNamespace(id=500)

        client = AsyncMock(side_effect=telegram)
        client.get_input_entity.return_value = self.peer
        client.get_peer_id.return_value = account_id
        client.is_connected = lambda: True
        client.send_message.side_effect = send_message
        return client

    async def publish(self, client, session_name, user_id):
        sender = SimpleNamespace(id=user_id, username=None, first_name="Alex", last_name=None)
        event = SimpleNamespace(id=5, get_input_chat=AsyncMock(return_value=types.InputPeerUser(user_id, 123)))
        await self.bridge.publish(client, self.chat, session_name, event, sender)

    def operator_message(self, message_id=200, topic_id=10, quote=None, sender_id=OWNER_ID, chat_id=CHAT_ID,
                         *, bot=False):
        reply = types.MessageReplyHeader(
            forum_topic=True, reply_to_msg_id=quote or topic_id, reply_to_top_id=topic_id if quote else None,
        )
        message = types.Message(id=message_id, peer_id=types.PeerChannel(456), message="hello", reply_to=reply)
        return SimpleNamespace(id=message_id, chat_id=chat_id, sender_id=sender_id, message=message,
                               get_sender=AsyncMock(return_value=types.User(id=sender_id, bot=bot)))

    async def test_simultaneous_messages_from_one_person_share_one_topic_across_sessions(self):
        await asyncio.gather(self.publish(self.first, "first", 42), self.publish(self.second, "second", 42))
        await self.publish(self.first, "first", 43)
        self.assertEqual(len(self.created_topics), 2)
        self.assertEqual(self.forwarded, [(101, 42, 10), (102, 42, 10), (101, 43, 11)])

    async def test_restart_keeps_topic_and_routes_quote_to_original_account(self):
        await self.publish(self.first, "first", 42)
        await self.publish(self.second, "second", 42)
        self.bridge = type(self.bridge)(self.path)
        await self.publish(self.second, "second", 42)
        self.assertEqual(len(self.created_topics), 1)
        await self.bridge.reply(self.second, self.operator_message(200, quote=100), self.clients)
        await self.bridge.reply(self.first, self.operator_message(201), self.clients)
        self.assertEqual(self.delivered, [(101, 42, "hello"), (102, 42, "hello")])

    async def test_any_human_in_tracked_topic_can_send_and_each_message_is_sent_once(self):
        await self.publish(self.first, "first", 42)
        for event in (
            self.operator_message(200, sender_id=999, bot=True),
            self.operator_message(201, sender_id=999, chat_id=CHAT_ID - 1),
            self.operator_message(202, sender_id=999, topic_id=11),
        ):
            await self.bridge.reply(self.first, event, self.clients)
        event = self.operator_message(203, sender_id=999)
        await asyncio.gather(self.bridge.reply(self.first, event, self.clients),
                             self.bridge.reply(self.second, event, self.clients))
        self.assertEqual(self.delivered, [(101, 42, "hello")])

    async def test_forwarded_messages_and_send_errors_from_bridge_accounts_do_not_echo(self):
        await self.publish(self.first, "first", 42)
        await self.bridge.reply(self.second, self.operator_message(100, sender_id=101), self.clients)
        await self.bridge.reply(self.second, self.operator_message(201, quote=998), self.clients)
        await self.bridge.reply(self.first, self.operator_message(202, sender_id=102), self.clients)
        self.bridge = type(self.bridge)(self.path)
        await self.bridge.reply(self.first, self.operator_message(100, sender_id=101), self.clients)
        await self.bridge.reply(self.first, self.operator_message(500, sender_id=102), self.clients)
        self.assertEqual(self.delivered, [])
        self.assertEqual(self.second.send_message.await_count, 1)

    async def test_unavailable_original_account_does_not_send_from_another_account(self):
        await self.publish(self.first, "first", 42)
        await self.publish(self.second, "second", 42)
        await self.bridge.reply(self.second, self.operator_message(quote=100), {"second": self.second})
        self.assertEqual(self.delivered, [])
        error = self.second.send_message.await_args
        self.assertEqual(error.args[0], CHAT_ID)
        self.assertEqual(error.kwargs["reply_to"], 10)
