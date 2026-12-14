import asyncio
import logging
import os
import sqlite3
from contextlib import closing, contextmanager

from telethon import utils
from telethon.tl import functions, types


class ReportTopics:
    """Связывает темы чата отчётов с личными переписками Telegram."""

    def __init__(self, path, timeout=60, label=""):
        self.path = path
        self.label = label
        self.timeout = timeout
        self.topic_lock = asyncio.Lock()
        self.queue_lock = asyncio.Lock()
        self._queue_ready = False
        self.known_chat_ids = None
        # Обновление форума может прийти раньше ответа Telegram на отправку.
        self.service_senders = set()

    @contextmanager
    def store(self):
        with closing(sqlite3.connect(self.path)) as db, db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS topics (
                    chat_id INTEGER NOT NULL, user_id INTEGER NOT NULL, topic_id INTEGER NOT NULL,
                    PRIMARY KEY (chat_id, user_id), UNIQUE (chat_id, topic_id)
                );
                CREATE TABLE IF NOT EXISTS incoming (
                    chat_id INTEGER NOT NULL, topic_id INTEGER NOT NULL, message_id INTEGER NOT NULL,
                    session_name TEXT NOT NULL, account_id INTEGER NOT NULL,
                    PRIMARY KEY (chat_id, topic_id, message_id)
                );
                CREATE TABLE IF NOT EXISTS handled (
                    chat_id INTEGER NOT NULL, message_id INTEGER NOT NULL,
                    PRIMARY KEY (chat_id, message_id)
                );
                CREATE TABLE IF NOT EXISTS report_queue (
                    account_id INTEGER NOT NULL, user_id INTEGER NOT NULL, source_id INTEGER NOT NULL,
                    random_id INTEGER NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
                    retry_at INTEGER DEFAULT 0, queued_at INTEGER NOT NULL,
                    alerted INTEGER NOT NULL DEFAULT 0,
                    PRIMARY KEY (account_id, user_id, source_id)
                );
                CREATE INDEX IF NOT EXISTS report_due ON report_queue(account_id, retry_at);
                CREATE TABLE IF NOT EXISTS report_sync (
                    account_id INTEGER PRIMARY KEY, since INTEGER NOT NULL
                );
            """)
            if not self._queue_ready:
                # Очередь прежней версии не хранила время поступления. Даём старым
                # записям пять минут на доставку с момента обновления базы.
                db.execute("BEGIN IMMEDIATE")
                columns = {row[1] for row in db.execute("PRAGMA table_info(report_queue)")}
                if "queued_at" not in columns:
                    db.execute("ALTER TABLE report_queue ADD COLUMN queued_at INTEGER")
                    db.execute("UPDATE report_queue SET queued_at = strftime('%s', 'now') WHERE retry_at IS NOT NULL")
                if "alerted" not in columns:
                    db.execute("ALTER TABLE report_queue ADD COLUMN alerted INTEGER NOT NULL DEFAULT 0")
                db.commit()
                self._queue_ready = True
            yield db

    def overdue_reports(self, cutoff):
        with self.store() as db:
            return db.execute(
                """SELECT rowid, account_id, queued_at FROM report_queue
                   WHERE retry_at IS NOT NULL AND queued_at < ? AND alerted = 0""", (cutoff,),
            ).fetchall()

    def mark_alerted(self, rows):
        with self.store() as db:
            db.executemany("UPDATE report_queue SET alerted = 1 WHERE rowid = ?",
                           ((row[0],) for row in rows))

    def knows_chat(self, chat_id):
        if self.known_chat_ids is None:
            if os.path.isfile(self.path):
                with self.store() as db:
                    self.known_chat_ids = {row[0] for row in db.execute("SELECT DISTINCT chat_id FROM topics")}
            else:
                self.known_chat_ids = set()
        return chat_id in self.known_chat_ids

    async def topic_for(self, client, chat_id, peer, sender):
        async with self.topic_lock:
            with self.store() as db:
                topic = db.execute(
                    "SELECT topic_id FROM topics WHERE chat_id = ? AND user_id = ?", (chat_id, sender.id),
                ).fetchone()
            if topic is not None:
                return topic[0]

            if sender.username:
                name = f"@{sender.username}"
            else:
                name = " ".join(part for part in (sender.first_name, sender.last_name) if part)
            suffix = f" ({sender.id})"
            name = " ".join(name.split()) or "Собеседник"
            title = f"{self.label} {name}".strip()[:128 - len(suffix)]
            request = functions.messages.CreateForumTopicRequest(peer=peer, title=title + suffix)
            result = await client(request)
            topic_id = self.sent_message_id(result, request.random_id, topic_created=True)

            with self.store() as db:
                db.execute("INSERT INTO topics VALUES (?, ?, ?)", (chat_id, sender.id, topic_id))
            if self.known_chat_ids is not None:
                self.known_chat_ids.add(chat_id)
            return topic_id

    @staticmethod
    def sent_message_id(result, random_id, topic_created=False):
        updates = result.updates
        for update in updates:
            if isinstance(update, types.UpdateMessageID) and update.random_id == random_id:
                return update.id
        if topic_created:
            for update in updates:
                if (isinstance(update, types.UpdateNewChannelMessage)
                        and isinstance(update.message.action, types.MessageActionTopicCreate)):
                    return update.message.id
        raise RuntimeError("Telegram не вернул ID сообщения в теме")

    async def publish(self, client, chat, session_name, event, sender, *, random_id=None):
        chat_id = utils.get_peer_id(types.PeerChannel(chat.id))
        peer = await client.get_input_entity(chat)
        source_peer = await event.get_input_chat()
        account_id = await client.get_peer_id("me")
        self.service_senders.add(account_id)
        topic_id = await self.topic_for(client, chat_id, peer, sender)
        request = functions.messages.ForwardMessagesRequest(
            from_peer=source_peer, id=[event.id], to_peer=peer, top_msg_id=topic_id,
            random_id=[random_id] if random_id is not None else None,
        )
        result = await client(request)
        forwarded_id = self.sent_message_id(result, request.random_id[0])
        with self.store() as db:
            db.execute(
                "INSERT OR IGNORE INTO incoming VALUES (?, ?, ?, ?, ?)",
                (chat_id, topic_id, forwarded_id, session_name, account_id),
            )
            if random_id is not None:
                # Маршрут ответа и подтверждение доставки сохраняются одной транзакцией.
                db.execute(
                    """UPDATE report_queue SET retry_at = NULL
                       WHERE account_id = ? AND user_id = ? AND source_id = ? AND random_id = ?""",
                    (account_id, sender.id, event.id, random_id),
                )

    def claim_reply(self, chat_id, topic_id, quote_id, message_id):
        with self.store() as db:
            topic = db.execute(
                "SELECT user_id FROM topics WHERE chat_id = ? AND topic_id = ?", (chat_id, topic_id),
            ).fetchone()
            if topic is None:
                return None
            if db.execute(
                "SELECT 1 FROM incoming WHERE chat_id = ? AND topic_id = ? AND message_id = ?",
                (chat_id, topic_id, message_id),
            ).fetchone() is not None:
                return None
            claim = db.execute("INSERT OR IGNORE INTO handled VALUES (?, ?)", (chat_id, message_id))
            if not claim.rowcount:
                return None
            route = db.execute(
                """SELECT session_name, account_id FROM incoming
                   WHERE chat_id = ? AND topic_id = ? AND (? IS NULL OR message_id = ?)
                   ORDER BY message_id DESC LIMIT 1""",
                (chat_id, topic_id, quote_id, quote_id),
            ).fetchone()
            return topic[0], route

    async def reply(self, observer, event, connected_clients):
        header = event.message.reply_to
        sender_id = event.sender_id
        if (not getattr(header, "forum_topic", False) or not sender_id
                or sender_id < 0 or sender_id in self.service_senders):
            return
        topic_id = header.reply_to_top_id or header.reply_to_msg_id
        if not topic_id or topic_id == 1:
            return
        sender = await asyncio.wait_for(event.get_sender(), self.timeout)
        if not isinstance(sender, types.User) or sender.bot or sender_id in self.service_senders:
            return
        quote_id = header.reply_to_msg_id if header.reply_to_msg_id != topic_id else None
        claim = self.claim_reply(event.chat_id, topic_id, quote_id, event.id)
        if claim is None:
            return
        user_id, route = claim

        if route is None:
            error = "Ответьте на входящее сообщение или напишите новое сообщение в теме."
        else:
            session_name, account_id = route
            client = connected_clients.get(session_name)
            if client is None or not client.is_connected():
                error = f"Аккаунт {session_name} сейчас не подключён."
            else:
                try:
                    async with asyncio.timeout(self.timeout):
                        if await client.get_peer_id("me") != account_id:
                            raise RuntimeError("Аккаунт сессии изменился")
                        message = event.message
                        if message.media and not isinstance(message.media, types.MessageMediaWebPage):
                            message = await client.get_messages(event.chat_id, ids=event.id)
                            if message is None:
                                raise RuntimeError("Вложение в теме недоступно")
                        await client.send_message(types.PeerUser(user_id), message)
                    return
                except TimeoutError:
                    error = f"Telegram не подтвердил отправку через {session_name}. Проверьте личку аккаунта."
                except Exception:
                    logging.exception("Не удалось отправить ответ через %s", session_name)
                    error = f"Не удалось отправить ответ через {session_name}. Подробности в журнале."

        async with asyncio.timeout(self.timeout):
            self.service_senders.add(await observer.get_peer_id("me"))
            notice = await observer.send_message(event.chat_id, f"⚠ {error}", reply_to=topic_id, parse_mode=None)
        with self.store() as db:
            db.execute("INSERT OR IGNORE INTO handled VALUES (?, ?)", (event.chat_id, notice.id))
