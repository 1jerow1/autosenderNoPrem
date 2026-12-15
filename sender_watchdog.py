"""Внешний наблюдатель за всеми профилями. Не открывает сессии Telegram."""

import argparse
import errno
import json
import logging
import os
import re
import subprocess
import sys
import time
import urllib.request
from pathlib import Path


ROOT = Path(__file__).resolve().parent
POLL_SECONDS = 5
GRACE_SECONDS = 60
RETRY_SECONDS = 60


def send_owner_message(text, owner_id, token_path):
    token = os.environ.get("AUTOSENDER_PROXY_BOT_TOKEN", "").strip()
    if not token:
        try:
            token = Path(token_path).read_text(encoding="utf-8-sig").strip()
        except FileNotFoundError:
            pass
    if not owner_id or not re.fullmatch(r"[0-9]+:[A-Za-z0-9_-]+", token):
        logging.error("Проверьте owner_id и токен бота для уведомлений")
        return False

    request = urllib.request.Request(
        f"https://api.telegram.org/bot{token}/sendMessage",
        data=json.dumps({"chat_id": owner_id, "text": text}, ensure_ascii=False).encode("utf-8"),
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(request, timeout=15) as response:
        result = json.load(response)
    if isinstance(result, dict) and result.get("ok") is True:
        return True
    logging.error("Telegram Bot API не подтвердил отправку уведомления")
    return False


def notify_owner(text):
    try:
        settings = json.loads((ROOT / "local_defaults.json").read_text(encoding="utf-8-sig"))
        return send_owner_message(text, settings["owner_id"], ROOT / "proxy_bot_token.txt")
    except Exception as exc:
        # Не записываем URL запроса с токеном в журнал.
        logging.error("Сбой уведомления о завершении работы (%s)", type(exc).__name__)
        return False


def acquire(handle):
    try:
        if os.name == "nt":
            import msvcrt
            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as exc:
        if exc.errno not in (errno.EACCES, errno.EAGAIN):
            raise
        return False
    return True


def locked(path):
    try:
        handle = path.open("rb", buffering=0)
    except FileNotFoundError:
        return False
    with handle:
        if os.name != "nt":
            return not acquire(handle)
        # Windows запрещает чтение заблокированного байта даже у пустого
        # файла. Сама проверка не занимает блокировку запуска профиля.
        try:
            handle.read(1)
        except PermissionError:
            return True
        return False


def sender_running(root):
    if locked(root / "auto_senderNoPrem.lock"):
        return True
    return any(locked(path) for path in (root / "clients").glob("*/auto_senderNoPrem.lock"))


def watch(running, notify):
    stopped_at = None
    retry_at = None
    while True:
        try:
            active = running()
        except OSError as exc:
            logging.warning("Не удалось проверить блокировки (%s)", type(exc).__name__)
            time.sleep(POLL_SECONDS)
            continue

        now = time.monotonic()
        if active and retry_at is None:
            stopped_at = None
        elif stopped_at is None:
            stopped_at = now
        elif now - stopped_at >= GRACE_SECONDS and (retry_at is None or now >= retry_at):
            if active:
                text = "🟢 AutoSender снова работает. Все профили были остановлены больше минуты."
            else:
                text = "🔴 AutoSender остановлен. Уже минуту не работает ни один профиль."
            if notify(text):
                logging.info("Владелец уведомлён об остановке")
                if not active and not running():
                    return
                stopped_at = retry_at = None
            else:
                retry_at = now + RETRY_SECONDS
        time.sleep(POLL_SECONDS)


def start_watchdog():
    """Запуск без общей консоли и без наследования канала запускающего скрипта."""
    if locked(ROOT / "sender_watchdog.lock"):
        return
    python = Path(sys.executable)
    options = {}
    if os.name == "nt":
        if python.with_name("pythonw.exe").is_file():
            python = python.with_name("pythonw.exe")
        options["creationflags"] = subprocess.CREATE_NO_WINDOW | subprocess.CREATE_NEW_PROCESS_GROUP
    else:
        options["start_new_session"] = True
    subprocess.Popen(
        [str(python), "-B", str(ROOT / "sender_watchdog.py"), "--watch"],
        cwd=ROOT, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        close_fds=True, **options,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--watch", action="store_true", help="работать в текущем процессе")
    mode.add_argument("--start", action="store_true", help="подключиться к работающим профилям в фоне")
    mode.add_argument("--status", action="store_true", help="показать состояние без отправки сообщений")
    args = parser.parse_args()
    guard = ROOT / "sender_watchdog.lock"
    if args.status:
        print("Наблюдатель активен" if locked(guard) else "Наблюдатель не запущен")
        print("Есть работающие профили" if sender_running(ROOT) else "Все профили остановлены")
    elif args.start:
        if not sender_running(ROOT):
            parser.error("Нет работающих профилей")
        start_watchdog()
    else:
        with guard.open("a+b") as handle:
            if not acquire(handle):
                return
            logging.basicConfig(filename=ROOT / "sender_watchdog.log", level=logging.INFO,
                                format="%(asctime)s %(levelname)s %(message)s", encoding="utf-8")
            logging.info("Наблюдатель запущен")
            watch(lambda: sender_running(ROOT), notify_owner)


if __name__ == "__main__":
    main()
