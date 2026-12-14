"""Доставка входящих в чат отчётов. Тексты и вложения остаются в Telegram."""

import asyncio
import logging
import secrets
from time import time

from telethon.tl import functions, types


STARTED_AT = int(time())
SYNC_INTERVAL = 300


class IncomingReports:
    def __init__(self, client, session_name, topics, get_chat, label):
        self.client = client
        self.session_name = session_name
        self.topics = topics
        self.get_chat = get_chat
        self.label = label
        self.account_id = None
        self.wake = asyncio.Event()
        self.live = {}

    async def query(self, sql, *params):
        # При одновременном запуске профиля десятки сессий обращаются к одной базе.
        # Не задерживаем получение событий Telegram, пока SQLite пишет на диск.
        def execute():
            with self.topics.store() as db:
                cursor = db.execute(sql, params)
                return cursor.fetchone() if cursor.description else cursor.rowcount

        async with self.topics.queue_lock:
            return await asyncio.to_thread(execute)

    async def identify(self):
        if self.account_id is None:
            account_id = await self.client.get_peer_id("me")
            await self.query("INSERT OR IGNORE INTO report_sync VALUES (?, ?)", account_id, STARTED_AT)
            self.account_id = account_id

    async def record(self, message):
        """Сохраняем ключ до первого запроса к чату отчётов, в том числе при повторном событии."""
        await self.identify()
        user_id = message.chat_id
        if (not message.is_private or message.out or message.action or not user_id
                or user_id in (self.account_id, 777000) or getattr(message.sender, "bot", False)):
            return False
        added = await self.query(
            """INSERT OR IGNORE INTO report_queue (account_id, user_id, source_id, random_id, queued_at)
               VALUES (?, ?, ?, ?, ?)""",
            self.account_id, user_id, message.id, secrets.randbits(63) or 1, int(time()),
        )
        if added:
            if len(self.live) < 100:
                self.live[user_id, message.id] = message
            self.wake.set()
        return bool(added)

    async def reconcile(self):
        """Сдвигаем границу лишь после полного прохода. Перекрытие покрывает задержки обновлений."""
        await self.identify()
        started = int(time())
        since, = await self.query("SELECT since FROM report_sync WHERE account_id = ?", self.account_id)
        recovered = 0
        async for dialog in self.client.iter_dialogs():
            if not dialog.date:
                continue
            if dialog.date.timestamp() < since:
                if dialog.pinned:
                    continue
                break
            if (not isinstance(dialog.entity, types.User) or dialog.entity.bot
                    or dialog.id in (self.account_id, 777000)):
                continue
            recent = []
            async for message in self.client.iter_messages(dialog.input_entity):
                if message.date.timestamp() < since:
                    break
                recent.append(message)
            for message in reversed(recent):
                recovered += await self.record(message)
        await self.query("UPDATE report_sync SET since = max(since, ?) WHERE account_id = ?",
                         started - 60, self.account_id)
        self.wake.set()
        if recovered:
            logging.info("[%s] Восстановлено входящих из истории: %d", self.session_name, recovered)

    async def sync_loop(self):
        while True:
            try:
                async with asyncio.timeout(SYNC_INTERVAL):
                    await self.reconcile()
            except Exception as exc:
                logging.warning("[%s] Не удалось сверить входящие: %s", self.session_name, type(exc).__name__)
                await asyncio.sleep(max(30, getattr(exc, "seconds", 0)))
            else:
                await asyncio.sleep(SYNC_INTERVAL)

    async def deliver(self, user_id, source_id, random_id):
        message = self.live.pop((user_id, source_id), None)
        if message is None:
            # Идентификаторы личных сообщений уникальны внутри аккаунта.
            message = await self.client.get_messages(None, ids=source_id)
        if message is None:
            raise LookupError("Исходное сообщение недоступно")
        if (message.id != source_id or message.chat_id != user_id or message.out
                or not message.is_private or message.action):
            raise ValueError("Исходное сообщение не соответствует очереди")
        sender = await message.get_sender()
        if sender is None or sender.id != user_id:
            raise ValueError("Не удалось определить собеседника")
        if sender.bot:
            return

        chat = await self.get_chat(self.client)
        if getattr(chat, "forum", False):
            await self.topics.publish(self.client, chat, self.session_name, message, sender, random_id=random_id)
            return
        sender_name = f"@{sender.username}" if sender.username else (sender.first_name or str(sender.id))
        text = (
            f"{self.label} 📩 Входящее на {self.session_name}\n"
            f"От: {sender_name} (id={sender.id})\n\n"
            f"{message.raw_text}"
        )
        await self.client(functions.messages.SendMessageRequest(
            peer=await self.client.get_input_entity(chat), message=text, random_id=random_id,
        ))

    async def process_next(self):
        """Один обработчик на аккаунт. NULL в retry_at исключает повторную пересылку."""
        await self.identify()
        row = await self.query(
            """SELECT user_id, source_id, random_id, attempts, retry_at FROM report_queue
               WHERE account_id = ? AND retry_at IS NOT NULL ORDER BY retry_at, source_id LIMIT 1""",
            self.account_id,
        )
        if row is None:
            return None
        user_id, source_id, random_id, attempts, retry_at = row
        if retry_at > time():
            return retry_at - time()
        try:
            async with asyncio.timeout(self.topics.timeout):
                await self.deliver(user_id, source_id, random_id)
            retry_at = None
        except Exception as exc:
            delay = max(min(30 * 2 ** min(attempts, 7), 3600), getattr(exc, "seconds", 0))
            retry_at = int(time()) + delay
            logging.warning("[%s] Входящее %s осталось в очереди (%s), повтор через %d с",
                            self.session_name, source_id, type(exc).__name__, delay)
        await self.query(
            """UPDATE report_queue SET retry_at = ?, attempts = attempts + 1
               WHERE account_id = ? AND user_id = ? AND source_id = ?""",
            retry_at, self.account_id, user_id, source_id,
        )
        return 0

    async def delivery_loop(self):
        while True:
            self.wake.clear()
            try:
                delay = await self.process_next()
            except Exception:
                logging.exception("[%s] Не удалось обработать очередь входящих", self.session_name)
                await asyncio.sleep(30)
                continue
            if delay != 0:
                try:
                    async with asyncio.timeout(delay):
                        await self.wake.wait()
                except asyncio.TimeoutError:
                    pass

    async def __aenter__(self):
        self.tasks = [asyncio.create_task(self.delivery_loop()), asyncio.create_task(self.sync_loop())]
        return self

    async def __aexit__(self, *exc):
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)
