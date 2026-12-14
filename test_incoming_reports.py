import asyncio
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from telethon.tl import functions, types

from incoming_reports import IncomingReports
from report_topics import ReportTopics


async def stream(*items):
    for item in items:
        if isinstance(item, Exception):
            raise item
        yield item


def stamp(seconds):
    return datetime.fromtimestamp(seconds, timezone.utc)


def message(number=10, user_id=42, date=1000, **flags):
    sender = types.User(id=user_id, first_name="Test", bot=flags.pop("bot", False))
    return SimpleNamespace(
        id=number, chat_id=user_id, date=stamp(date), is_private=True, action=None,
        sender=sender, get_sender=AsyncMock(return_value=sender), out=flags.pop("out", False),
        get_input_chat=AsyncMock(return_value=types.InputPeerUser(user_id, 123)), raw_text="text",
        **flags,
    )


class InboxTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.topics = ReportTopics(Path(directory.name) / "reports.sqlite3")
        self.client = AsyncMock()
        self.client.get_peer_id.return_value = 101
        self.client.get_input_entity.return_value = types.InputPeerChannel(456, 123)
        self.get_chat = AsyncMock(return_value=SimpleNamespace(forum=False, id=456))
        self.inbox = self.restart()
        self.dialog = SimpleNamespace(date=stamp(1200), pinned=False, id=42,
                                      entity=types.User(id=42), input_entity=types.InputPeerUser(42, 123))
        self.enterContext(patch("incoming_reports.STARTED_AT", 1000))
        self.clock = self.enterContext(patch("incoming_reports.time", return_value=1200))

    def restart(self):
        return IncomingReports(self.client, "test", self.topics, self.get_chat, "[main]")

    def query(self, sql):
        with self.topics.store() as db:
            return db.execute(sql).fetchall()

    async def test_timeout_survives_restart_and_reuses_request_id(self):
        original = message()
        self.client.side_effect = [asyncio.TimeoutError(), SimpleNamespace(id=500)]
        self.client.get_messages.return_value = original
        await self.inbox.record(original)
        with self.assertLogs(level="WARNING"):
            await self.inbox.process_next()
        second = self.restart()
        self.assertEqual(await second.process_next(), 30)
        self.clock.return_value += 30
        await second.process_next()
        first, retry = [call.args[0] for call in self.client.await_args_list]
        self.assertIsInstance(retry, functions.messages.SendMessageRequest)
        self.assertEqual(first.random_id, retry.random_id)
        self.client.disconnect.assert_not_awaited()
        self.assertFalse(await second.record(original))
        self.assertIsNone(await second.process_next())

    async def test_bad_invite_does_not_block_next_message(self):
        self.get_chat.side_effect = [ValueError("invite"), self.get_chat.return_value]
        await self.inbox.record(message())
        await self.inbox.record(message(11))
        with self.assertLogs(level="WARNING"):
            await self.inbox.process_next()
        await self.inbox.process_next()
        self.assertEqual(self.query("SELECT source_id, retry_at FROM report_queue ORDER BY source_id"),
                         [(10, 1230), (11, None)])

    async def test_forum_retry_saves_route_and_receipt(self):
        self.get_chat.return_value.forum = True
        requests = []

        async def send(request):
            if isinstance(request, functions.messages.CreateForumTopicRequest):
                update = types.UpdateMessageID(id=21, random_id=request.random_id)
            else:
                self.assertIsInstance(request, functions.messages.ForwardMessagesRequest)
                requests.append(request)
                if len(requests) == 1:
                    raise ConnectionError
                update = types.UpdateMessageID(id=22, random_id=request.random_id[0])
            return SimpleNamespace(updates=[update])

        self.client.side_effect = send
        self.client.get_messages.return_value = message()
        await self.inbox.record(message())
        with self.assertLogs(level="WARNING"):
            await self.inbox.process_next()
        self.clock.return_value += 31
        await self.restart().process_next()
        self.assertEqual(requests[0].random_id, requests[1].random_id)
        self.assertEqual(self.query("SELECT topic_id, message_id, account_id FROM incoming"), [(21, 22, 101)])
        self.assertEqual(self.query("SELECT retry_at FROM report_queue"), [(None,)])

    async def test_recover_after_downtime_without_old_history_or_duplicate_live_events(self):
        pinned = SimpleNamespace(date=stamp(500), pinned=True)
        self.client.iter_dialogs = lambda: stream(pinned, self.dialog)
        self.client.iter_messages = lambda peer: stream(message(12, out=True), message(11, date=1150),
                                                         message(), message(9, date=999))
        await self.inbox.record(message())
        await self.inbox.reconcile()
        self.assertEqual(self.query("SELECT since FROM report_sync"), [(1140,)])
        self.client.iter_messages = lambda peer: stream(message(13, date=1200), message(11, date=1150))
        self.clock.return_value += 500
        with patch("incoming_reports.STARTED_AT", 1700):
            await self.restart().reconcile()
        self.assertEqual(self.query("SELECT source_id FROM report_queue ORDER BY source_id"), [(10,), (11,), (13,)])
        self.client.send_message.assert_not_awaited()

    async def test_partial_scan_keeps_checkpoint(self):
        self.client.iter_dialogs = lambda: stream(self.dialog, ConnectionError())
        self.client.iter_messages = lambda peer: stream(message())
        with self.assertRaises(ConnectionError):
            await self.inbox.reconcile()
        self.assertEqual(self.query("SELECT since FROM report_sync"), [(1000,)])
        self.assertFalse(await self.inbox.record(message()))

    async def test_separate_accounts_and_no_bot_outgoing_or_self_messages(self):
        for ignored in (message(bot=True), message(out=True), message(user_id=101), message(user_id=777000)):
            self.assertFalse(await self.inbox.record(ignored))
        self.assertTrue(await self.inbox.record(message()))
        self.client.get_peer_id.return_value = 102
        other = self.restart()
        self.assertIsNone(await other.process_next())
        self.assertTrue(await other.record(message()))
        self.assertEqual(self.query("SELECT account_id FROM report_queue ORDER BY account_id"), [(101,), (102,)])

    async def test_missing_or_mismatched_message_is_never_sent(self):
        await self.inbox.record(message())
        self.client.get_messages.side_effect = [None, message(user_id=99)]
        with self.assertLogs(level="WARNING"):
            for _ in range(2):
                await self.restart().process_next()
                self.clock.return_value += 60
        self.client.assert_not_awaited()
        self.assertEqual(self.query("SELECT attempts FROM report_queue WHERE retry_at IS NOT NULL"), [(2,)])

    async def test_cancelled_worker_keeps_pending_and_stops_cleanly(self):
        entered = asyncio.Event()

        async def block(client):
            entered.set()
            await asyncio.Event().wait()

        self.get_chat.side_effect = block
        self.client.iter_dialogs = lambda: stream()
        async with self.inbox:
            await self.inbox.record(message())
            await asyncio.wait_for(entered.wait(), timeout=3)
        self.assertTrue(all(task.done() for task in self.inbox.tasks))
        self.assertEqual(self.query("SELECT retry_at FROM report_queue"), [(0,)])
