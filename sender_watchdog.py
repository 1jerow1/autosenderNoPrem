"""Внешний наблюдатель за всеми профилями. Не открывает сессии Telegram."""

import argparse
import errno
import json
import logging
import os
import re
import signal
import subprocess
import sys
import time
import urllib.request
from pathlib import Path


ROOT = Path(__file__).resolve().parent
POLL_SECONDS = 5
GRACE_SECONDS = 60
RETRY_SECONDS = 60
RESTART_WINDOW = 15 * 60
MAX_RESTARTS = 3
RESTART_FLAG = "auto_senderNoPrem.restart"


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


def enable_restart(directory):
    """Вызывается только после захвата блокировки рабочего профиля."""
    flag = Path(directory) / RESTART_FLAG
    previous = signal.getsignal(signal.SIGINT)

    def manual_stop(signum, frame):
        try:
            flag.unlink(missing_ok=True)
        finally:
            if callable(previous):
                previous(signum, frame)
            else:
                raise KeyboardInterrupt

    signal.signal(signal.SIGINT, manual_stop)
    flag.write_text(str(os.getpid()), encoding="ascii")


def profile_paths(root):
    yield "", root
    for path in (root / "clients").glob("*"):
        if path.is_dir() and re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,39}", path.name, re.I):
            yield path.name, path


def can_restart(directory):
    if not (directory / RESTART_FLAG).is_file():
        return False
    config = directory / ("local_defaults.json" if directory == ROOT else "settings.json")
    try:
        settings = json.loads(config.read_text(encoding="utf-8-sig"))
    except (OSError, ValueError):
        return False
    return isinstance(settings, dict) and settings.get("send_mode", "burst") in ("burst", "spread")


def restart_profiles(names):
    """У нового общего окна своя консоль, поэтому в нём снова доступен Ctrl+C."""
    python = Path(sys.executable)
    env = os.environ.copy()
    for key in ("AUTOSENDER_CLIENT", "AUTOSENDER_CONSOLE_LABEL", "AUTOSENDER_WATCH_LAUNCHER"):
        env.pop(key, None)
    env["AUTOSENDER_RESTART_PROFILES"] = json.dumps(sorted(names))
    options = {}
    if os.name == "nt":
        python = python.with_name("python.exe")
        options["creationflags"] = subprocess.CREATE_NEW_CONSOLE
    subprocess.Popen([str(python), str(ROOT / "launch_all_clients.py")],
                     cwd=ROOT, env=env, close_fds=True, **options)


class RestartMonitor:
    """Восстанавливает только профили, которые наблюдатель уже видел в работе."""

    def __init__(self, notify, initial=None):
        self.notify = notify
        self.tracked = {} if initial is None else {initial: None}
        self.attempts = {}
        self.waiting = set()
        self.notices = []
        self.next_notice = 0

    def check(self):
        now = time.monotonic()
        active = False
        due = set()
        directories = dict(profile_paths(ROOT))
        for name in self.tracked.keys() - directories.keys():
            del self.tracked[name]
            self.attempts.pop(name, None)
            self.waiting.discard(name)
        for name, directory in directories.items():
            if locked(directory / "auto_senderNoPrem.lock"):
                active = True
                self.tracked[name] = None
                if name in self.waiting:
                    self.waiting.remove(name)
                    self.notices.append(f"🟢 [{name or 'main'}] Профиль снова запущен.")
                continue
            if name not in self.tracked:
                continue
            if not (directory / RESTART_FLAG).is_file():
                self.tracked.pop(name)
                self.waiting.discard(name)
                self.attempts.pop(name, None)
                continue
            if self.tracked[name] is None:
                self.tracked[name] = now + GRACE_SECONDS
            if now < self.tracked[name]:
                continue
            recent = [t for t in self.attempts.get(name, []) if now - t < RESTART_WINDOW]
            if len(recent) >= MAX_RESTARTS or not can_restart(directory):
                reason = "исчерпаны три попытки за 15 минут" if len(recent) >= MAX_RESTARTS else "проверьте настройки"
                self.notices.append(f"🔴 [{name or 'main'}] Автозапуск остановлен, {reason}. Нужен ручной запуск.")
                self.tracked.pop(name)
                self.attempts.pop(name, None)
                self.waiting.discard(name)
                continue
            if not locked(directory / "auto_senderNoPrem.lock"):
                self.attempts[name] = recent + [now]
                self.tracked[name] = now + GRACE_SECONDS
                self.waiting.add(name)
                due.add(name)

        if due:
            labels = ", ".join(sorted(name or "main" for name in due))
            try:
                restart_profiles(due)
                self.notices.append(f"🔄 AutoSender остановился. Перезапускаю профили – {labels}.")
            except OSError as exc:
                self.notices.append(f"🔴 Не удалось запустить {labels} ({type(exc).__name__}).")

        if self.notices and now >= self.next_notice:
            text = "\n".join(self.notices)
            logging.info("%s", text)
            if self.notify(text):
                self.notices.clear()
            self.next_notice = now + RETRY_SECONDS if self.notices else 0
        return active or bool(self.tracked) or bool(self.notices)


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


def start_watchdog(profile=None):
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
    command = [str(python), "-B", str(ROOT / "sender_watchdog.py"), "--watch"]
    if profile is not None:
        command.append("--initial=" + profile)
    subprocess.Popen(
        command,
        cwd=ROOT, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        close_fds=True, **options,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--initial", help=argparse.SUPPRESS)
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
            watch(RestartMonitor(notify_owner, args.initial).check, notify_owner)


if __name__ == "__main__":
    main()
