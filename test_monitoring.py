import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch

from monitoring import ProfileMonitor
from report_topics import ReportTopics


class MonitorTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "reports.sqlite3"
        self.topics = ReportTopics(self.path)
        self.notify = AsyncMock(return_value=True)
        self.monitor = ProfileMonitor("[test]", self.topics, self.notify)
        self.clock = self.enterContext(patch("monitoring.monotonic", return_value=1000))
        self.wall = self.enterContext(patch("monitoring.time", return_value=1000))

    def enqueue(self, source, queued_at=1000, retry_at=3000):
        with self.topics.store() as db:
            db.execute(
                """INSERT INTO report_queue (account_id,user_id,source_id,random_id,queued_at,retry_at)
                   VALUES (1, 12345678, ?, 987654, ?, ?)""",
                (source, queued_at, retry_at),
            )

    async def test_notifies_once_after_five_minutes_even_if_next_retry_is_later(self):
        self.enqueue(1)
        self.enqueue(2, retry_at=None)
        self.enqueue(3, queued_at=1100)
        self.wall.return_value = 1300
        await self.monitor.check_reports()
        self.notify.assert_not_awaited()
        self.wall.return_value += 1
        await self.monitor.check_reports()
        self.notify.assert_awaited_once()
        alert = self.notify.await_args.args[0]
        self.assertIn("[test]", alert)
        self.assertIn("задержек – 1", alert)
        self.assertNotIn("12345678", alert)
        restarted = ProfileMonitor("[test]", ReportTopics(self.path), self.notify)
        await restarted.check_reports()
        self.notify.assert_awaited_once()
        self.wall.return_value += 100
        await restarted.check_reports()
        self.assertEqual(self.notify.await_count, 2)

    async def test_failed_notification_retried_without_claiming_later_messages(self):
        self.enqueue(1)
        self.wall.return_value = 1600
        self.notify.return_value = False
        await self.monitor.check_reports()
        self.assertEqual(len(self.topics.overdue_reports(1300)), 1)

        async def confirmed(text):
            self.enqueue(2)
            return True

        self.notify.side_effect = confirmed
        await self.monitor.check_reports()
        self.assertEqual(len(self.topics.overdue_reports(1300)), 1)

    async def test_migration_preserves_existing_queue_and_ignores_delivered_rows(self):
        db = sqlite3.connect(self.path)
        try:
            db.executescript("""
                CREATE TABLE report_queue(account_id INTEGER, user_id INTEGER, source_id INTEGER,
                    random_id INTEGER, attempts INTEGER, retry_at INTEGER,
                    PRIMARY KEY (account_id, user_id, source_id));
                INSERT INTO report_queue VALUES (1, 2, 3, 4, 5, 600);
                INSERT INTO report_queue VALUES (1, 2, 4, 5, 6, NULL);
            """)
        finally:
            db.close()
        rows = self.topics.overdue_reports(10**10)
        self.assertEqual(len(rows), 1)
        self.assertGreater(rows[0][2], 0)
        with self.topics.store() as db:
            self.assertEqual(db.execute("SELECT source_id, attempts, retry_at FROM report_queue ORDER BY source_id")
                             .fetchall(), [(3, 5, 600), (4, 6, None)])
        self.topics.mark_alerted(rows)
        self.assertFalse(ReportTopics(self.path).overdue_reports(10**10))

    async def test_outage_and_stall_grouped_and_recovery_only_after_progress(self):
        clients = {"open": Mock(is_connected=Mock(return_value=True)),
                   "+123456789": Mock(is_connected=Mock(return_value=False))}
        for name in (*clients, "missing", "removed"):
            self.monitor.heartbeat(name)
        self.monitor.forget("removed")
        self.clock.return_value += 299
        await self.monitor.check_accounts(clients)
        self.notify.assert_not_awaited()
        self.clock.return_value += 1
        await self.monitor.check_accounts(clients)
        self.notify.assert_awaited_once()
        text = self.notify.await_args.args[0]
        self.assertIn("Нет связи", text)
        self.assertIn("Нет активности", text)
        self.assertIn("missing", text)
        self.assertIn("open", text)
        self.assertIn("…6789", text)
        self.assertNotIn("+123456789", text)
        self.assertNotIn("removed", text)
        clients["+123456789"].is_connected.return_value = True
        await self.monitor.check_accounts(clients)
        self.notify.assert_awaited_once()
        self.monitor.heartbeat("+123456789")
        await self.monitor.check_accounts(clients)
        self.assertIn("восстановлена", self.notify.await_args.args[0])
        await self.monitor.check_accounts(clients)
        self.assertEqual(self.notify.await_count, 2)

    async def test_active_session_and_failed_alert(self):
        clients = {"active": Mock(is_connected=Mock(return_value=True))}
        self.monitor.heartbeat("active")
        self.monitor.heartbeat("offline")
        self.clock.return_value += 280
        self.monitor.heartbeat("active")
        self.clock.return_value += 60
        self.notify.side_effect = [False, True]
        for _ in range(3):
            await self.monitor.check_accounts(clients)
        self.assertEqual(self.notify.await_count, 2)
        self.assertNotIn("active", self.notify.await_args.args[0])
