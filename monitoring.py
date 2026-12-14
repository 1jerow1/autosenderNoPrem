"""Проверки одного профиля. Уведомления отправляются независимо от рабочих сессий."""

import asyncio
import logging
from time import monotonic, time


CHECK_INTERVAL = 30
ALERT_AFTER = 5 * 60


def session_list(names):
    labels = ["…" + name[-4:] if name.lstrip("+").isdigit() else name[:32]
              for name in sorted(names)[:40]]
    if len(names) > len(labels):
        labels.append(f"ещё {len(names) - len(labels)}")
    return ", ".join(labels)


class ProfileMonitor:
    def __init__(self, label, topics, notify):
        self.label = label
        self.topics = topics
        self.notify = notify
        self.progress = {}
        self.alerted = set()

    def heartbeat(self, name):
        self.progress[name] = monotonic()

    def forget(self, name):
        self.progress.pop(name, None)
        self.alerted.discard(name)

    async def check_accounts(self, clients):
        now = monotonic()
        offline, stalled, recovered = set(), set(), set()
        for name, last in self.progress.items():
            client = clients.get(name)
            connected = client is not None and client.is_connected()
            if now - last >= ALERT_AFTER:
                if name not in self.alerted:
                    (stalled if connected else offline).add(name)
            elif connected and name in self.alerted:
                recovered.add(name)

        lines = []
        if offline:
            lines.append(f"🔴 Нет связи с Telegram. Сессии ({len(offline)}) – {session_list(offline)}")
        if stalled:
            lines.append(f"🟠 Нет активности при открытом соединении. Сессии ({len(stalled)}) – {session_list(stalled)}")
        if recovered:
            lines.append(f"🟢 Работа восстановлена ({len(recovered)}) – {session_list(recovered)}")
        if not lines:
            return
        text = f"{self.label} Проверка аккаунтов за последние {ALERT_AFTER // 60} мин\n" + "\n".join(lines)
        logging.info("%s", text)
        if await self.notify(text):
            self.alerted.update((offline | stalled) & self.progress.keys())
            self.alerted.difference_update(recovered)

    async def check_reports(self):
        now = int(time())
        async with self.topics.queue_lock:
            rows = await asyncio.to_thread(self.topics.overdue_reports, now - ALERT_AFTER)
        if not rows:
            return
        minutes = (now - min(row[2] for row in rows)) // 60
        count = len({row[1] for row in rows})
        text = (f"{self.label} ⚠️ Задержка доставки в чат отчётов\n"
                f"Новых задержек – {len(rows)}, аккаунтов – {count}. "
                f"Самое долгое ожидание – {minutes} мин. Повторные попытки продолжаются.")
        logging.warning("%s", text)
        if await self.notify(text):
            async with self.topics.queue_lock:
                await asyncio.to_thread(self.topics.mark_alerted, rows)

    async def run(self, clients):
        while True:
            for check, args in ((self.check_accounts, (clients,)), (self.check_reports, ())):
                try:
                    await check(*args)
                except Exception as exc:
                    logging.error("%s Ошибка мониторинга %s (%s)", self.label, check.__name__, type(exc).__name__)
            await asyncio.sleep(CHECK_INTERVAL)
