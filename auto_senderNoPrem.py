import asyncio
import errno
import hashlib
import random
import os
import re
import json
import logging
import logging.handlers
import shutil
import socks
import threading
import urllib.error
import urllib.parse
import urllib.request
logging.getLogger("telethon").setLevel(logging.ERROR)
logging.getLogger("telethon.network").setLevel(logging.ERROR)
logging.getLogger("telethon.extensions").setLevel(logging.ERROR)

from datetime import datetime, time, timedelta
from contextlib import contextmanager
from time import monotonic, sleep

from telethon import TelegramClient, errors, events, utils
from telethon.extensions import markdown
from telethon.errors import FloodWaitError, ChatWriteForbiddenError, RPCError, UnauthorizedError, AuthKeyError, PeerFloodError
from telethon.tl.functions import PingRequest
from telethon.tl.functions.channels import JoinChannelRequest
from telethon.errors import UserAlreadyParticipantError
from telethon.errors import InviteHashExpiredError, InviteHashInvalidError
from telethon.tl.functions.messages import ImportChatInviteRequest, SendReactionRequest
from telethon.tl.types import ReactionEmoji
from telethon.tl.functions.chatlists import CheckChatlistInviteRequest, JoinChatlistInviteRequest
from telethon.tl.types.chatlists import ChatlistInviteAlready
from telethon.tl.types import PeerChannel, PeerChat, PeerUser, MessageEntityBold, MessageEntityItalic

from launch_all_clients import format_client_label
from incoming_reports import IncomingReports
from monitoring import ProfileMonitor
from report_topics import ReportTopics
from sender_watchdog import send_owner_message, start_watchdog
# ------------------- Настройки -------------------
# Аккаунты, прокси и текст рассылки больше не хранятся в коде — см.:
#   sessions/*.session — просто кладём готовый .session файл в папку sessions/,
#               он подхватывается автоматически (api_id/api_hash — см.
#               DEFAULT_API_ID ниже, ничего вписывать не нужно)
#   sessions.txt        — НЕОБЯЗАТЕЛЬНО: переопределить auto_reply для конкретной
#                         сессии (session_name | auto_reply), если нужно
#                         привязать её к другому клиенту
#   proxies.txt         — список прокси, host:port:username:password по одной на строку
#   proxy_bindings.json — закреплённые пары session -> proxy (создаётся и обновляется автоматически)
#   messages/<client>.txt — текст рассылки для конкретного клиента (клиент берётся
#                           из @username в поле auto_reply конкретного аккаунта)
#   messages/default.txt  — текст рассылки, если для клиента аккаунта своего файла нет
#   autoreply/<client>.txt / autoreply/default.txt — текст автоответа в личку по
#                           тому же принципу; если файла нет — берётся текст
#                           прямо из поля auto_reply в sessions.txt
# ACCOUNTS собирается автоматически при старте из этих файлов, см. build_accounts().


ENDING_PHRASES = [
    "🔥",
    "👉",
    "💥 ",
    "🎯 ",
    "📦",
    "✨",
    "🔥",
    "🎁 ",
    "⚡",
    "🔔 ",
    "💎 ",
    "📢 ",
    "🛒",
    "💡 ",
    "🌟 ",
    "📩",
    "🎉 ",
    "🔥 ",
    "📲 ",
    "🔥 ",
    "💯",
    "📌",
    "⭐ ",
    "✨",
    "👍",
    "📦",
    "💥 ",
    "🔥 ",
    "📌",
    "🎯",
    "💬 ",
    "✨",
    "🔥 ",
    "🌐 ",
    "⚡",
    "💎",
    "🎁 ",
    "🌟",
    "💬"
]


PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))
CLIENTS_DIR = os.path.join(PROJECT_DIR, "clients")
CLIENT_NAME = os.environ.get("AUTOSENDER_CLIENT", "").strip()
CLIENT_NAME_PATTERN = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,39}")
if CLIENT_NAME and not CLIENT_NAME_PATTERN.fullmatch(CLIENT_NAME):
    raise SystemExit("AUTOSENDER_CLIENT: допустимы латинские буквы, цифры, дефис и подчёркивание")
BASE_DIR = os.path.join(CLIENTS_DIR, CLIENT_NAME) if CLIENT_NAME else PROJECT_DIR


def read_client_settings(directory):
    path = os.path.join(directory, "settings.json")
    with open(path, encoding="utf-8-sig") as file:
        settings = json.load(file)
    if not isinstance(settings, dict):
        raise ValueError("В settings.json ожидается объект JSON")
    owner_id = settings.get("owner_id")
    link = settings.get("report_chat_link")
    first_day_view_only = settings.get("first_day_view_only", True)
    invite = re.fullmatch(r"(?:https?://)?t\.me/(?:\+|joinchat/)([A-Za-z0-9_-]+)",
                          link.strip() if isinstance(link, str) else "", re.IGNORECASE)
    if owner_id is not None and (type(owner_id) is not int or owner_id <= 0):
        raise ValueError("owner_id должен быть числовым Telegram ID или null")
    if invite is None:
        raise ValueError("Укажите отдельную приватную ссылку report_chat_link")
    if type(first_day_view_only) is not bool:
        raise ValueError("first_day_view_only должно быть true или false")
    return owner_id, f"https://t.me/+{invite[1]}", first_day_view_only


FIRST_DAY_VIEW_ONLY = True
if CLIENT_NAME:
    try:
        CLIENT_OWNER_ID, CLIENT_REPORT_LINK, FIRST_DAY_VIEW_ONLY = read_client_settings(BASE_DIR)
    except (OSError, ValueError) as e:
        raise SystemExit(f"Профиль {CLIENT_NAME}, {os.path.join(BASE_DIR, 'settings.json')}\n{e}")

LOG_FILE = os.path.join(BASE_DIR, "log_forwarder.txt")
# Keep the entire folder configuration together, even if a file is missing.
FOLDER_INVITE_LINKS_FILE = os.path.join(BASE_DIR, "folder_invite_links.txt")
GROUPS_DIR = PROJECT_DIR
if CLIENT_NAME and ((CLIENT_NAME == "daiPoparit" and os.path.isfile(FOLDER_INVITE_LINKS_FILE))
                    or any(os.path.isfile(os.path.join(BASE_DIR, name))
                           for name in ("groups.txt", "groups_joined.txt", "folder_invite_link.txt"))):
    GROUPS_DIR = BASE_DIR
GROUPS_FILE = os.path.join(GROUPS_DIR, "groups.txt")  # источник для make_folder_link.py
SESSIONS_FILE = os.path.join(BASE_DIR, "sessions.txt")
PROXIES_FILE = os.path.join(PROJECT_DIR, "proxies.txt")
PROXY_BINDINGS_FILE = os.path.join(PROJECT_DIR, "proxy_bindings.json")
MESSAGES_DIR = os.path.join(BASE_DIR, "messages")
AUTOREPLY_DIR = os.path.join(BASE_DIR, "autoreply")
SESSIONS_DIR = os.path.join(BASE_DIR, "sessions")
ACCOUNTS_STATE_DIR = os.path.join(BASE_DIR, "accounts")  # accounts/<session_name>/ — состояние аккаунта
ACCOUNTS_PER_PROXY = 2  # Лимит только для новых привязок

# Proxyline (https://panel.proxyline.net/) — ключ API из личного кабинета.
# Раз в PROXY_EXPIRY_CHECK_INTERVAL секунд проверяем срок прокси, которые
# реально используются (есть в proxies.txt и закреплены хотя бы за одной
# сессией в proxy_bindings.json), и по PROXY_EXPIRY_STAGES пишем владельцу через бота.
# Пустой ключ — проверка выключена.
# Ключ хранится НЕ в коде: переменная окружения PROXYLINE_API_KEY или файл
# proxyline_api_key.txt рядом со скриптом — чтобы код можно было показывать
# и пересылать, не раздавая доступ к кабинету Proxyline.
PROXYLINE_API_KEY_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "proxyline_api_key.txt")


def _load_proxyline_api_key():
    key = os.environ.get("PROXYLINE_API_KEY", "").strip()
    if key:
        return key
    try:
        with open(PROXYLINE_API_KEY_FILE, "r", encoding="utf-8-sig") as f:
            return f.read().strip()
    except FileNotFoundError:
        return ""


PROXYLINE_API_KEY = _load_proxyline_api_key()
PROXYLINE_API_URL = "https://panel.proxyline.net/api/proxies/"
# Предупреждения об окончании прокси: за 3 дня, за сутки и когда закончился —
# каждое один раз на срок.
PROXY_EXPIRY_STAGES = [("3d", timedelta(days=3)), ("1d", timedelta(days=1)), ("expired", timedelta(0))]
PROXY_EXPIRY_CHECK_INTERVAL = 3600
PROXY_EXPIRY_NOTIFIED_FILE = os.path.join(BASE_DIR, "proxy_expiry_notified.json")  # proxy -> date_end, о котором уже предупредили

# api_id/api_hash официального Telegram Desktop — именно с ними обычно уже
# авторизованы готовые .session, сконвертированные из tdata (opentele и т.п.).
# Если какому-то конкретному .session нужны другие api_id/api_hash — это
# редкий случай, для него сессию проще выпустить/переавторизовать отдельно.
try:
    with open(os.path.join(PROJECT_DIR, "local_defaults.json"), encoding="utf-8-sig") as file:
        LOCAL_DEFAULTS = json.load(file)
except FileNotFoundError:
    LOCAL_DEFAULTS = {}

DEFAULT_API_ID = LOCAL_DEFAULTS.get("api_id")
DEFAULT_API_HASH = LOCAL_DEFAULTS.get("api_hash")
MAIN_OWNER_ID = LOCAL_DEFAULTS.get("owner_id")
OWNER_ID = CLIENT_OWNER_ID if CLIENT_NAME else MAIN_OWNER_ID
# Общий для всех профилей токен бота: AUTOSENDER_PROXY_BOT_TOKEN или этот файл.
PROXY_BOT_TOKEN_FILE = os.path.join(PROJECT_DIR, "proxy_bot_token.txt")

cycle_target_minutes = 60
min_pause_between_msgs = 60.0
max_pause_between_msgs = 120.0
human_pause_range = (10.0, 60.0)
min_msg_time = 6
max_flood_wait = 600
rehab_after_long_flood = 3600
MAX_PER_CYCLE = None

# Режим отправки внутри цикла (cycle_target_minutes) — переключается тут в коде:
#   "spread" — сообщения размазаны по всему циклу с паузами между ними
#              (min/max_pause_between_msgs, human_pause_range), как обычно.
#   "burst"  — все сообщения уходят подряд почти без пауз (BURST_PAUSE_RANGE),
#              а затем аккаунт ждёт до конца цикла, как и в "spread".
SEND_MODE = "burst"
BURST_PAUSE_RANGE = (1.0, 3.0)

# Проверка спам-статуса через свой SpamBot (/start перед каждым циклом и
# перед вечерним отчётом) — выключается тут одной строкой.
ENABLE_SPAMBOT_CHECK = False

# Эти аккаунты (имя .session без расширения) стартуют первыми, остальные — за
# ними в обычном порядке. Меняется только очередь старта, а не порядок
# ACCOUNTS, от которого зависит распределение прокси.
FIRST_IN_QUEUE = ["100"]


def next_cycle_start(account, now):
    # Отсчёт от открытия рассылки каждый день, независимо от прошлых задержек.
    queue = sorted(
        (a["session_name"] for a in ACCOUNTS if a["session_name"] not in PENDING_REMOVAL),
        key=lambda name: (name not in FIRST_IN_QUEUE, name),
    )
    name = account["session_name"]
    if name not in queue:
        return now
    period = timedelta(minutes=cycle_target_minutes)
    opening = datetime.combine(now.date(), SEND_START)
    first = opening + period * queue.index(name) / len(queue)
    target = first
    if now > first:
        target += ((now - first) // period) * period
        if target < now:
            target += period
    if target.date() != now.date() or target.time() > SEND_END:
        return first + timedelta(days=1)
    return target


async def wait_for_cycle(client, account):
    now = datetime.now()
    target = next_cycle_start(account, now)
    log(account, "info", f"Следующий цикл рассылки в {target:%d.%m %H:%M:%S}")
    await rest_with_keepalive(client, account, (target - now).total_seconds())


# Прогрев нового аккаунта: первые несколько дней паузы между сообщениями
# увеличиваются в N раз (день 1 — самый медленный тем, дальше быстрее),
# затем аккаунт переходит на обычный темп рассылки.
WARMUP_MULTIPLIERS = [3.0, 2.0, 1.5]  # множитель паузы для дня 1, 2, 3

# Прогрев нового аккаунта: жёсткий суточный лимит на число отправленных
# сообщений (индекс = день с первого запуска, день 1 = 0). Помимо более
# длинных пауз это ограничивает и сам объём отправок за сутки, так что
# аккаунт набирает обороты постепенно, а не спамит на полную мощность с
# первого дня. После конца списка — лимита нет.
#
WARMUP_SEND_LIMITS = [150, 300, 500, 800]


def get_warmup_multiplier(first_day):
    day_index = (datetime.now().date() - first_day).days
    if 0 <= day_index < len(WARMUP_MULTIPLIERS):
        return WARMUP_MULTIPLIERS[day_index]
    return 1.0


def is_warming_up(first_day):
    """True первые len(WARMUP_MULTIPLIERS) дней жизни аккаунта."""
    day_index = (datetime.now().date() - first_day).days
    return 0 <= day_index < len(WARMUP_MULTIPLIERS)


def effective_send_mode(first_day):
    """
    Пока аккаунт "прогревается" (первые несколько дней) — всегда паузы
    между сообщениями (режим "spread"), независимо от глобального SEND_MODE:
    именно быстрая рассылка сразу по многим группам свежим аккаунтом и есть
    тот паттерн, который антиспам-боты в группах ловят почти мгновенно.
    После прогрева аккаунт переходит на общий режим (SEND_MODE).
    """
    if is_warming_up(first_day):
        return "spread"
    return SEND_MODE


def get_warmup_limit(first_day, limits):
    """Суточный лимит для текущего дня прогрева или None, если лимита уже нет."""
    day_index = (datetime.now().date() - first_day).days
    if 0 <= day_index < len(limits):
        return limits[day_index]
    return None

os.makedirs(BASE_DIR, exist_ok=True)
# Лог ротируется в полночь: log_forwarder.txt — только текущие сутки, прошлые
# дни — log_forwarder.txt.ГГГГ-ММ-ДД, хранится LOG_KEEP_DAYS последних дней.
# Раньше это был один бесконечный файл (к ноябрю — 170+ МБ).
LOG_KEEP_DAYS = 30
LOG_FORMAT = "%(asctime)s | %(levelname)s | %(message)s"
console_handler = logging.StreamHandler()
console_label = format_client_label(
    PROJECT_DIR, CLIENT_NAME, console_handler.stream, os.environ.get("AUTOSENDER_CONSOLE_LABEL")
)
console_handler.setFormatter(logging.Formatter(f"{console_label} {LOG_FORMAT}"))
logging.basicConfig(
    level=logging.INFO,
    format=LOG_FORMAT,
    handlers=[
        logging.handlers.TimedRotatingFileHandler(
            LOG_FILE, when="midnight", backupCount=LOG_KEEP_DAYS, encoding="utf-8"
        ),
        console_handler
    ]
)

# Сколько дней хранить send_logs/<сессия>_<дата>.txt (по ним считается
# дневная статистика и правило «0 сообщений за день»; старые никому не нужны).
SEND_LOGS_KEEP_DAYS = 60


def atomic_write_text(path, text):
    """Пишет файл целиком или не пишет вовсе: сначала во временный файл рядом,
    потом подменяет. Если ПК выключится посреди записи, останется старая
    версия, а не обрезанный файл (обрезанный JSON раньше молча читался как
    «пусто» — и, например, все прокси переназначались заново)."""
    tmp = f"{path}.tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(text)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def atomic_write_json(path, data):
    atomic_write_text(path, json.dumps(data, ensure_ascii=False, indent=2))


def read_json_file(path, default):
    """JSON из файла; если файла нет — default. Если файл битый — громко
    пишем об этом в лог и откладываем его в сторону (.corrupt-<время>), чтобы
    не потерять улики и не перезаписать молча."""
    if not os.path.exists(path):
        return default
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception as e:
        aside = f"{path}.corrupt-{datetime.now().strftime('%Y%m%d-%H%M%S')}"
        try:
            os.replace(path, aside)
        except OSError:
            aside = "(не удалось отложить)"
        logging.error(f"❗ Файл {os.path.basename(path)} повреждён ({e!r}) — отложен как {os.path.basename(aside)}, используем значение по умолчанию")
        return default


# Фоновые задачи (create_task) нужно где-то держать: asyncio хранит на них
# только слабую ссылку, и задача без ссылки может быть собрана сборщиком
# мусора посреди работы. Плюс исключение в такой задаче раньше терялось молча.
BACKGROUND_TASKS = set()


def spawn(coro, description):
    task = asyncio.create_task(coro)
    BACKGROUND_TASKS.add(task)

    def _done(t):
        BACKGROUND_TASKS.discard(t)
        if not t.cancelled() and t.exception() is not None:
            logging.error(f"❗ Фоновая задача «{description}» упала: {t.exception()!r}")

    task.add_done_callback(_done)
    return task

# ------------------- Утилиты -------------------
SEND_LOGS_DIR = os.path.join(BASE_DIR, "send_logs")
os.makedirs(SEND_LOGS_DIR, exist_ok=True)
os.makedirs(MESSAGES_DIR, exist_ok=True)
os.makedirs(AUTOREPLY_DIR, exist_ok=True)
os.makedirs(SESSIONS_DIR, exist_ok=True)
os.makedirs(ACCOUNTS_STATE_DIR, exist_ok=True)


# ------------------- Аккаунты / прокси / сообщения из файлов -------------------
def discover_sessions(base_dir):
    """
    Готовые .session файлы просто кладутся в папку sessions/ — вводить их
    вручную никуда не нужно. Аккаунтом становится любой файл "*.session" в
    base_dir (кроме служебных "*.session-journal"), имя аккаунта — имя файла
    без расширения. Список отсортирован, чтобы порядок был стабильным между
    запусками (это важно для распределения прокси).
    """
    if not os.path.isdir(base_dir):
        return []
    names = []
    for f in os.listdir(base_dir):
        if not f.endswith(".session") or not os.path.isfile(os.path.join(base_dir, f)):
            continue
        name = os.path.splitext(f)[0]
        if is_sync_conflict_copy(name):
            if name not in _WARNED_CONFLICT_COPIES:
                _WARNED_CONFLICT_COPIES.add(name)
                logging.warning(
                    f"⚠ {f} — конфликтная копия облачной синхронизации, НЕ запускаем её: "
                    f"это тот же аккаунт, что и оригинал, а два подключения с одним ключом "
                    f"Telegram может убить оба. Удалите этот файл вручную."
                )
            continue
        names.append(name)
    return sorted(names)


# Synology Drive (и OneDrive/Dropbox) при конфликте кладут рядом копию файла
# с пометкой вроде "+852..._DESKTOP-XXX_нояб.-04-223518-2026_Conflict.session".
_WARNED_CONFLICT_COPIES = set()


def is_sync_conflict_copy(name):
    lowered = name.lower()
    return "conflict" in lowered or "конфликт" in lowered


def load_session_overrides(path):
    """
    sessions.txt необязателен и нужен только чтобы переопределить auto_reply
    для конкретного .session (например, привязать аккаунт к другому клиенту).
    Формат строки: session_name | auto_reply
    Пустые строки и строки, начинающиеся с "#", игнорируются. Для сессий,
    которых нет в этом файле, auto_reply просто пустой.
    """
    overrides = {}
    if not os.path.exists(path):
        return overrides

    with open(path, "r", encoding="utf-8") as f:
        for line_num, raw_line in enumerate(f, start=1):
            line = raw_line.strip()
            if not line or line.startswith("#"):
                continue

            parts = [p.strip() for p in line.split("|", 1)]
            session_name = parts[0]
            if not session_name:
                logging.error(f"sessions.txt:{line_num}: не указано имя сессии — {line!r}")
                continue

            overrides[session_name] = parts[1] if len(parts) > 1 else ""

    return overrides


def load_proxies(path):
    """proxies.txt: одна строка на прокси, вида host:port:username:password
    (или host:port, если без авторизации). Возвращает список сырых строк —
    именно они служат ключом в proxy_bindings.json."""
    if not os.path.exists(path):
        return []
    return [
        line.strip()
        for line in open(path, "r", encoding="utf-8")
        if line.strip() and not line.strip().startswith("#")
    ]


def parse_proxy_line(line):
    parts = line.split(":")
    if len(parts) == 2:
        host, port = parts
        return {"type": "socks5", "addr": host, "port": int(port)}
    if len(parts) == 4:
        host, port, username, password = parts
        return {
            "type": "socks5",
            "addr": host,
            "port": int(port),
            "username": username,
            "password": password,
        }
    logging.error(
        f"proxies.txt: не удалось разобрать строку прокси {line!r} "
        f"(ожидается host:port или host:port:username:password)"
    )
    return None


def load_proxy_bindings(path):
    return read_json_file(path, {})


def save_proxy_bindings(path, bindings):
    atomic_write_json(path, bindings)


def client_directories():
    yield "", PROJECT_DIR
    if os.path.isdir(CLIENTS_DIR):
        with os.scandir(CLIENTS_DIR) as entries:
            for entry in sorted(entries, key=lambda entry: entry.name):
                if CLIENT_NAME_PATTERN.fullmatch(entry.name) and entry.is_dir():
                    yield entry.name, entry.path


def proxy_binding_key(session_name, client_name=CLIENT_NAME):
    return f"{client_name}/{session_name}" if client_name else session_name


@contextmanager
def proxy_bindings_lock():
    lock_path = PROXY_BINDINGS_FILE + ".lock"
    deadline = monotonic() + 10
    while (lock := try_lock_file(lock_path)) is None:
        if monotonic() >= deadline:
            raise TimeoutError("Общий файл привязок прокси занят")
        sleep(0.05)
    with lock:
        yield


def release_proxy_binding(session_name):
    """Снимает закрепление прокси за сессией (например, если саму сессию
    удалили как нерабочую) — освободившееся место займёт другой аккаунт."""
    with proxy_bindings_lock():
        bindings = load_proxy_bindings(PROXY_BINDINGS_FILE)
        if bindings.pop(proxy_binding_key(session_name), None) is not None:
            save_proxy_bindings(PROXY_BINDINGS_FILE, bindings)


def assign_proxies(session_names, proxy_lines, bindings_path, accounts_per_proxy=ACCOUNTS_PER_PROXY):
    """
    Сохраняет действующие пары сессия → прокси, даже если на прокси уже
    больше аккаунтов, чем допускает текущий лимит. Новые привязки получают
    наименее загруженный прокси с числом аккаунтов ниже accounts_per_proxy.
    При равной загрузке используется первый прокси по порядку в proxies.txt.
    """
    bindings = load_proxy_bindings(bindings_path)
    proxy_set = set(proxy_lines)
    session_set = set(session_names)

    stale = [s for s, p in bindings.items() if p not in proxy_set or s not in session_set]
    for s in stale:
        if bindings[s] not in proxy_set:
            logging.warning(f"{s}: закреплённый прокси больше не в proxies.txt — освобождаем слот")
        else:
            logging.warning(f"{s}: сессии больше нет в sessions/ — освобождаем слот прокси")
        del bindings[s]

    usage = {}
    for p in bindings.values():
        usage[p] = usage.get(p, 0) + 1

    changed = bool(stale)
    for session_name in session_names:
        if session_name in bindings:
            continue
        free = [p for p in proxy_lines if usage.get(p, 0) < accounts_per_proxy]
        # min() по загрузке; при равенстве берётся первый по порядку в proxies.txt.
        assigned = min(free, key=lambda p: usage.get(p, 0)) if free else None
        if assigned is None:
            logging.warning(
                f"{session_name}: нет свободного прокси (лимит {accounts_per_proxy} "
                f"аккаунта/прокси исчерпан) — без прокси не подключаем, ждём свободный"
            )
            continue
        bindings[session_name] = assigned
        usage[assigned] = usage.get(assigned, 0) + 1
        changed = True

    if changed:
        save_proxy_bindings(bindings_path, bindings)

    return bindings


def assign_shared_proxies(local_session_names):
    with proxy_bindings_lock():
        names = dict.fromkeys(
            proxy_binding_key(session, client_name)
            for client_name, directory in client_directories()
            for session in discover_sessions(os.path.join(directory, "sessions"))
        )
        names.update(dict.fromkeys(proxy_binding_key(name) for name in local_session_names))
        return assign_proxies(list(names), load_proxies(PROXIES_FILE), PROXY_BINDINGS_FILE)


def build_accounts():
    session_names = discover_sessions(SESSIONS_DIR)
    if not session_names:
        logging.error(f"В {SESSIONS_DIR} не найдено ни одного .session файла — нечего запускать")
        return []

    return make_accounts(session_names, session_names)


def make_accounts(new_names, all_names):
    """Аккаунты для new_names; прокси раздаются с учётом всех сессий all_names
    (assign_proxies заодно снимает привязки у сессий, которых больше нет)."""
    overrides = load_session_overrides(SESSIONS_FILE)
    bindings = assign_shared_proxies(all_names)

    accounts = []
    for session_name in new_names:
        proxy_line = bindings.get(proxy_binding_key(session_name))
        accounts.append({
            "session_name": session_name,
            "api_id": DEFAULT_API_ID,
            "api_hash": DEFAULT_API_HASH,
            "auto_reply": overrides.get(session_name, ""),
            "proxy": parse_proxy_line(proxy_line) if proxy_line else None,
        })
    return accounts


# session_name -> подключённый TelegramClient для авторизованных аккаунтов
# (см. account_sender).
CONNECTED_CLIENTS = {}

# session_name аккаунтов, для которых в этом процессе уже запущен
# account_sender — чтобы session_watcher не запускал их второй раз.
STARTED_SESSIONS = set()

# session_name аккаунтов, которые нужно удалить при следующей проверке в
# главном цикле (account_sender) — например, если за весь день не было ни
# одной успешной отправки. Само удаление делает главный цикл (не тот, кто
# сюда добавил), чтобы не рвать клиент из-под текущей отправки.
PENDING_REMOVAL = set()


def remove_dead_session(account):
    """После отключения клиента удаляет .session и журнал, освобождает прокси."""
    session_path = get_session_path(account)
    for suffix in ("", "-journal"):
        try:
            os.remove(session_path + suffix)
        except FileNotFoundError:
            pass
        except Exception as e:
            log(account, "warning", f"⚠ Не удалось удалить {session_path}{suffix}: {e}")
    release_proxy_binding(account["session_name"])
    forget_account(account)


def forget_account(account):
    """Убирает аккаунт из живых списков процесса: отчёт больше не считает его
    в «N из M», а если файл сессии с тем же именем положат заново — его
    подхватит session_watcher."""
    name = account["session_name"]
    CONNECTED_CLIENTS.pop(name, None)
    ACCOUNTS[:] = [a for a in ACCOUNTS if a["session_name"] != name]
    STARTED_SESSIONS.discard(name)
    MONITOR.forget(name)


# Сессии, которые не отвечают на подключение (при том что их прокси работает),
# не удаляются, а переносятся сюда — это обратимо: вернуть файл в sessions/
# и он подхватится без перезапуска (см. session_watcher).
DEAD_SESSIONS_DIR = os.path.join(BASE_DIR, "sessions_dead")


def quarantine_session(account, reason):
    os.makedirs(DEAD_SESSIONS_DIR, exist_ok=True)
    session_path = get_session_path(account)
    stamp = datetime.now().strftime("%Y%m%d-%H%M%S")
    moved = []
    for suffix in ("", "-journal"):
        src = session_path + suffix
        if not os.path.exists(src):
            continue
        dst = os.path.join(DEAD_SESSIONS_DIR, f"{account['session_name']}.session{suffix}")
        if os.path.exists(dst):
            dst = os.path.join(DEAD_SESSIONS_DIR, f"{account['session_name']}_{stamp}.session{suffix}")
        try:
            shutil.move(src, dst)
            moved.append(os.path.basename(dst))
        except Exception as e:
            log(account, "warning", f"⚠ Не удалось перенести {src} в sessions_dead/: {e}")
    release_proxy_binding(account["session_name"])
    forget_account(account)
    log(account, "error", f"☠ {reason} — сессия перенесена в sessions_dead/ ({', '.join(moved) or 'файлов нет'}), прокси освобождён")
    spawn(send_to_report_chat(
        f"☠ Сессия {account['session_name']} перенесена в sessions_dead/: {reason}"
    ), f"сообщение о карантине {account['session_name']}")


def send_proxy_bot_message(text):
    return send_owner_message(text, MAIN_OWNER_ID, PROXY_BOT_TOKEN_FILE)


async def send_proxy_alert(text):
    """Доставляет уведомление в личный чат владельца с ботом."""
    try:
        return await asyncio.to_thread(send_proxy_bot_message, text)
    except urllib.error.HTTPError as error:
        logging.error("Telegram Bot API отклонил уведомление о прокси (HTTP %s)", error.code)
    except (OSError, ValueError) as error:
        # URL запроса содержит токен: в журнал пишем только тип ошибки.
        logging.error("Не удалось отправить уведомление о прокси через бота (%s)", type(error).__name__)
    return False


def get_message_file_path(account):
    """messages/<client>.txt, где <client> — @username из auto_reply аккаунта.
    Если своего файла для клиента нет — messages/default.txt."""
    client = get_client_username(account)
    if client:
        per_client = os.path.join(MESSAGES_DIR, f"{client}.txt")
        if os.path.exists(per_client):
            return per_client
    return os.path.join(MESSAGES_DIR, "default.txt")


def load_message_text(account):
    """Текст рассылки читается заново при каждой отправке, чтобы правки в
    messages/*.txt подхватывались на лету, без перезапуска скрипта."""
    path = get_message_file_path(account)
    if not os.path.exists(path):
        return None
    with open(path, "r", encoding="utf-8") as f:
        text = f.read().strip()
    return text or None


def get_autoreply_file_path(account):
    """autoreply/<client>.txt, где <client> — @username из auto_reply аккаунта.
    Если своего файла для клиента нет — autoreply/default.txt."""
    client = get_client_username(account)
    if client:
        per_client = os.path.join(AUTOREPLY_DIR, f"{client}.txt")
        if os.path.exists(per_client):
            return per_client
    return os.path.join(AUTOREPLY_DIR, "default.txt")


def load_autoreply_text(account):
    """
    Текст автоответа берётся из autoreply/<client>.txt или autoreply/default.txt
    (читается заново при каждом ответе, правки подхватываются на лету). Если
    подходящего файла нет или он пуст — используется текст прямо из поля
    auto_reply в sessions.txt (для простых случаев без отдельного файла).
    """
    path = get_autoreply_file_path(account)
    if os.path.exists(path):
        with open(path, "r", encoding="utf-8") as f:
            text = f.read().strip()
        if text:
            return text
    return account.get("auto_reply") or None


def get_client_username(account):
    """
    Достаёт @username клиента из поля auto_reply (например,
    'ПИСАТЬ СЮДА: @BigPar_Smoke' → 'BigPar_Smoke'). Если у аккаунта своего
    auto_reply нет (сессия просто брошена в sessions/ без записи в
    sessions.txt) — берём клиента из autoreply/default.txt, куда обычно и
    вписывают контакт, когда клиент один на все такие аккаунты.
    """
    match = re.search(r"@(\w+)", account.get("auto_reply", ""))
    if match:
        return match.group(1)

    default_path = os.path.join(AUTOREPLY_DIR, "default.txt")
    if os.path.exists(default_path):
        with open(default_path, "r", encoding="utf-8") as f:
            match = re.search(r"@(\w+)", f.read())
        if match:
            return match.group(1)

    return None


REPORT_CHAT_LINK = LOCAL_DEFAULTS.get("report_chat_link")


DEFAULT_REPORT_CHAT_LINK = REPORT_CHAT_LINK
if CLIENT_NAME:
    REPORT_CHAT_LINK = CLIENT_REPORT_LINK
REPORT_CHAT_ID = None
REPORT_LABEL = f"[{CLIENT_NAME or 'main'}]"


def get_daily_report_path(account):
    date_str = datetime.now().strftime("%Y-%m-%d")
    filename = f"{account['session_name']}_{date_str}.txt"
    return os.path.join(SEND_LOGS_DIR, filename)

def append_send_log(account, group):
    path = get_daily_report_path(account)
    with open(path, "a", encoding="utf-8") as f:
        f.write(f"{datetime.now().strftime('%H:%M:%S')} → {group}\n")


def log(account, level, msg):
    prefix = f"[{account['session_name']}] "
    if level == "info":
        logging.info(prefix + msg)
    elif level == "warning":
        logging.warning(prefix + msg)
    elif level == "error":
        logging.error(prefix + msg)


async def stop_account(client, account, e):
    """
    Аккаунт забанен/деактивирован/сессия отозвана — retry здесь бессмысленны.
    Логируем один раз понятной причиной и глушим клиента, вместо того чтобы
    ловить это как обычную ошибку и долбить дальше по кругу вечно.
    """
    log(account, "error", f"☠ Аккаунт мёртв/забанен ({e.__class__.__name__}: {e}) — останавливаем этот аккаунт")
    try:
        await client.disconnect()
    except Exception:
        pass

def load_groups(path):
    if not os.path.exists(path):
        return []
    return [
        line.strip()
        for line in open(path, "r", encoding="utf-8-sig")
        if line.strip()
    ]


def get_account_state_dir(account):
    path = os.path.join(ACCOUNTS_STATE_DIR, account["session_name"])
    # Раньше папка аккаунта лежала прямо рядом со скриптом — переносим её
    # один раз, чтобы не потерять дату первого запуска (прогрев) и прочее.
    legacy = os.path.join(BASE_DIR, account["session_name"])
    if not CLIENT_NAME and not os.path.isdir(path) and os.path.isdir(legacy):
        shutil.move(legacy, path)
    os.makedirs(path, exist_ok=True)
    return path


def get_bad_chats_file(account):
    return os.path.join(get_account_state_dir(account), "bad_chats.txt")


def get_first_day_file(account):
    return os.path.join(get_account_state_dir(account), "first_run_date.txt")


def get_account_first_day(account):
    """
    Дата самого первого запуска аккаунта в этом скрипте. Если файла ещё
    нет — это первый запуск вообще, фиксируем сегодняшнюю дату навсегда.
    """
    f = get_first_day_file(account)
    if os.path.exists(f):
        try:
            with open(f, "r", encoding="utf-8") as fh:
                stored = fh.read().strip()
            return datetime.strptime(stored, "%Y-%m-%d").date()
        except Exception as e:
            log(account, "error", f"❗ first_run_date.txt повреждён ({e!r}) — считаем сегодняшний день первым")
    today = datetime.now().date()
    atomic_write_text(f, today.strftime("%Y-%m-%d"))
    return today


def get_warmup_activity_file(account):
    return os.path.join(get_account_state_dir(account), "warmup_activity.json")


def load_warmup_activity(account):
    """Счётчики подписок/отправок за сегодня: {"date", "joins", "sends"}.
    Если сохранённая дата — не сегодняшняя, счётчики считаются обнулёнными."""
    today = datetime.now().strftime("%Y-%m-%d")
    data = read_json_file(get_warmup_activity_file(account), None)
    if isinstance(data, dict) and data.get("date") == today:
        return data
    return {"date": today, "joins": 0, "sends": 0}


def bump_warmup_activity(account, field, count=1):
    """Увеличивает сегодняшний счётчик (joins/sends) и сохраняет его. Возвращает новое значение."""
    data = load_warmup_activity(account)
    data[field] = data.get(field, 0) + count
    atomic_write_json(get_warmup_activity_file(account), data)
    return data[field]


def extract_invite_hash(group):
    """
    Для приватных инвайт-ссылок (t.me/+hash или t.me/joinchat/hash) отдаёт
    сам hash — с ним вступают через ImportChatInviteRequest, а не через
    JoinChannelRequest (тот работает только для публичных @username-групп).
    Для обычных публичных ссылок/юзернеймов возвращает None.
    """
    g = group.strip().split("?")[0]
    for prefix in ("https://t.me/", "http://t.me/", "t.me/"):
        if g.lower().startswith(prefix):
            g = g[len(prefix):]
            break
    if g.startswith("+"):
        return g[1:]
    if g.lower().startswith("joinchat/"):
        return g[len("joinchat/"):]
    return None


# Доля групп, в которых состоит аккаунт, которая закрепляется за ним для
# отправки — чтобы разные аккаунты не рекламировались хором в одних и тех же
# группах и не спалили друг друга админам/антиспам-ботам разом.
GROUPS_SHARE_PER_ACCOUNT = 0.6


def get_assigned_groups_file(account):
    return os.path.join(get_account_state_dir(account), "assigned_groups.json")


def get_account_groups(account, all_groups, order_day=None):
    """Возвращает доступные группы в сохранённом порядке текущего дня."""
    available = set(all_groups)
    if not available:
        return []

    today = (order_day or datetime.now().date()).isoformat()
    path = get_assigned_groups_file(account)
    data = read_json_file(path, None)
    if isinstance(data, dict) and data.get("date") == today:
        saved = data.get("groups")
        if isinstance(saved, list) and saved and all(isinstance(group, str) for group in saved):
            return [group for group in saved if group in available]

    count = max(1, round(len(available) * GROUPS_SHARE_PER_ACCOUNT))
    assigned = random.sample(sorted(available), count)
    atomic_write_json(path, {"date": today, "groups": assigned})
    return assigned


async def _do_join(client, group):
    """Вступает в группу: по инвайт-хэшу (приватная ссылка t.me/+... или
    t.me/joinchat/...) через ImportChatInviteRequest, иначе как раньше —
    через JoinChannelRequest (публичный @username/t.me/username)."""
    invite_hash = extract_invite_hash(group)
    if invite_hash:
        await client(ImportChatInviteRequest(invite_hash))
    else:
        await client(JoinChannelRequest(group))


FOLDER_INVITE_LINK_FILE = os.path.join(GROUPS_DIR, "folder_invite_link.txt")


def extract_folder_slug(link):
    """Из ссылки-папки (t.me/addlist/<slug>) достаёт сам slug для
    Check/JoinChatlistInviteRequest. См. make_folder_link.py."""
    s = link.strip()
    for prefix in ("https://t.me/addlist/", "http://t.me/addlist/", "t.me/addlist/"):
        if s.lower().startswith(prefix):
            return s[len(prefix):]
    return s.rsplit("/", 1)[-1]


def chatlist_peers_to_input(peers, chats, users):
    chat_by_id = {c.id: c for c in chats}
    user_by_id = {u.id: u for u in users}
    result = []
    for peer in peers:
        entity = None
        if isinstance(peer, PeerChannel):
            entity = chat_by_id.get(peer.channel_id)
        elif isinstance(peer, PeerChat):
            entity = chat_by_id.get(peer.chat_id)
        elif isinstance(peer, PeerUser):
            entity = user_by_id.get(peer.user_id)
        if entity is not None:
            result.append(utils.get_input_peer(entity))
    return result


def join_wait_file(account):
    return os.path.join(get_account_state_dir(account), "join_wait.json")


async def wait_between_joins(client, account, seconds):
    path = join_wait_file(account)
    atomic_write_json(path, datetime.now().timestamp() + seconds)
    await rest_with_keepalive(client, account, seconds)
    os.remove(path)


async def run_first_day_join(client, account, request, description):
    # Обрабатываем и короткие FloodWait, которые Telethon обычно ждёт сам.
    previous = client.flood_sleep_threshold
    try:
        client.flood_sleep_threshold = 0
        return await run_with_timeout(client, account, request, description)
    finally:
        client.flood_sleep_threshold = previous


def is_group_join_error(exc):
    """Ошибки конкретной группы, при которых можно продолжить обход списка."""
    if isinstance(exc, (errors.UsernameNotOccupiedError, errors.UsernameInvalidError,
                        errors.ChannelPrivateError, errors.ChannelInvalidError,
                        errors.ChannelPublicGroupNaError, errors.UserBannedInChannelError,
                        errors.ChatAdminInviteRequiredError, errors.InviteRequestSentError,
                        UserAlreadyParticipantError)):
        return True
    # При разрешении @username Telethon оборачивает ошибку Telegram в ValueError.
    if isinstance(exc, ValueError):
        return (isinstance(exc.__cause__, errors.UsernameNotOccupiedError)
                or str(exc).startswith(('No user has "', 'Cannot find any entity corresponding to "',
                                        'Could not find the input entity for ')))
    # Имя может теперь указывать на пользователя вместо группы.
    return isinstance(exc, TypeError) and str(exc).endswith(" to any kind of InputChannel.")


async def resume_join_wait(client, account):
    path = join_wait_file(account)
    if os.path.exists(path):
        until = read_json_file(path, None)
        if until is None:
            return False
        remaining = until - datetime.now().timestamp()
        if remaining > 0:
            await rest_with_keepalive(client, account, remaining)
        os.remove(path)
    return True


async def join_first_day_groups(client, account, first_day):
    """Однократный проход по публичным группам daiPoparit без ссылки-папки."""
    if not await resume_join_wait(client, account):
        return
    if not is_lurk_only_day(first_day):
        return
    allowed = {g.rstrip("/").rsplit("/", 1)[-1].lower().lstrip("@")
               for g in load_groups(FOLDER_GROUPS_FILE)}
    targets = {}
    for group in load_groups(GROUPS_FILE):
        match = re.fullmatch(r"(?:https?://t\.me/|@)?([a-z][a-z0-9_]{3,31})/?", group, re.I)
        if match and match[1].lower() in allowed:
            targets[match[1].lower()] = None
    if not targets:
        return
    joined = await run_with_timeout(client, account, get_joined_groups(client, account),
                                    "проверка членства в группах")
    for group in joined:
        targets.pop(group.rsplit("/", 1)[-1].lower(), None)
    for index, name in enumerate(targets):
        if index:
            delay = random.randint(10, 60)
            log(account, "info", f"Пауза перед следующим вступлением: {delay} с")
            await wait_between_joins(client, account, delay)
        while True:
            if not is_lurk_only_day(first_day):
                return
            try:
                await run_first_day_join(client, account, _do_join(client, name), "вступление в группу")
                log(account, "info", f"Вступление в @{name} выполнено")
                break
            except FloodWaitError as exc:
                delay = exc.seconds + random.randint(120, 180)
                log(account, "warning", f"FloodWait {exc.seconds} с, пауза {delay} с перед повтором")
                await wait_between_joins(client, account, delay)
            except (UnauthorizedError, AuthKeyError):
                raise
            except (RPCError, ValueError, TypeError, OSError) as exc:
                if is_group_join_error(exc):
                    log(account, "warning", f"Пропускаем @{name} – {exc}")
                    break
                if isinstance(exc, TypeError):
                    raise
                log(account, "warning", f"Вступления остановлены – {exc}")
                return


async def join_folder(client, account, slug, first_day=None):
    """Проверяет состав папки перед каждым запросом на вступление."""
    result = await client(CheckChatlistInviteRequest(slug))
    missing = result.missing_peers if isinstance(result, ChatlistInviteAlready) else result.peers
    peers = chatlist_peers_to_input(missing, result.chats, result.users)
    if len(peers) != len(missing):
        raise ValueError("Не удалось определить все чаты папки")
    if not peers:
        return 0
    if first_day is not None and not is_lurk_only_day(first_day):
        return None
    await client(JoinChatlistInviteRequest(slug, peers=peers))
    bump_warmup_activity(account, "joins", len(peers))
    return len(peers)


async def bulk_join_via_folder_link(client, account):
    """Однократное вступление по обычной ссылке профиля."""
    links = load_groups(FOLDER_INVITE_LINK_FILE)
    if not links:
        return
    try:
        count = await join_folder(client, account, extract_folder_slug(links[0]))
        if count:
            log(account, "info", f"Вступили в {count} чатов по ссылке на папку")
    except (UnauthorizedError, AuthKeyError):
        raise
    except FloodWaitError as exc:
        log(account, "warning", f"FloodWait при вступлении по ссылке на папку ({exc.seconds} с)")
    except (RPCError, ValueError) as exc:
        log(account, "warning", f"Не удалось обработать ссылку на папку – {exc}")


async def join_first_day_folders(client, account, first_day):
    """Обе папки daiPoparit через уже подключённый клиент с прокси аккаунта."""
    if not build_proxy(account):
        log(account, "error", "Вступления отменены – у аккаунта нет прокси")
        return
    if not await resume_join_wait(client, account) or not is_lurk_only_day(first_day):
        return

    links = load_groups(FOLDER_INVITE_LINKS_FILE)
    if not links:
        log(account, "warning", "Файл folder_invite_links.txt пуст")
        return
    progress = os.path.join(get_account_state_dir(account), "joined_folders.json")
    completed = set(read_json_file(progress, []))
    for index, link in enumerate(links, 1):
        label = f"Папка {index}/{len(links)}"
        if not re.fullmatch(r"(?:https?://)?t[.]me/addlist/[A-Za-z0-9_-]+", link, re.I):
            log(account, "warning", f"{label} – некорректная ссылка, пропускаем")
            continue
        slug = extract_folder_slug(link)
        key = hashlib.sha256(slug.encode()).hexdigest()
        if key in completed:
            continue
        while is_lurk_only_day(first_day):
            try:
                count = await run_first_day_join(
                    client, account, join_folder(client, account, slug, first_day), label,
                )
            except (UnauthorizedError, AuthKeyError):
                raise
            except FloodWaitError as exc:
                delay = exc.seconds + random.randint(120, 180)
                log(account, "warning", f"{label} – FloodWait {exc.seconds} с, пауза {delay} с")
                await wait_between_joins(client, account, delay)
                continue
            except (InviteHashExpiredError, InviteHashInvalidError) as exc:
                log(account, "warning", f"{label} – ссылка недоступна ({type(exc).__name__})")
                break
            except (RPCError, ValueError, OSError) as exc:
                log(account, "warning", f"{label} – вступления остановлены ({type(exc).__name__})")
                return

            if count is None:
                return
            completed.add(key)
            atomic_write_json(progress, sorted(completed))
            log(account, "info", f"{label} – новых чатов {count}")
            if count and index < len(links):
                delay = random.randint(10, 60)
                log(account, "info", f"Пауза перед следующей папкой – {delay} с")
                await wait_between_joins(client, account, delay)
            break


# def load_bad_chats(account):
#     f = get_bad_chats_file(account)
#     if not os.path.exists(f):
#         return set()
#     return {
#         line.strip()
#         for line in open(f, "r", encoding="utf-8")
#         if line.strip()
#     }


# def save_bad_chat(account, chat):
#     with open(get_bad_chats_file(account), "a", encoding="utf-8") as f:
#         f.write(chat + "\n")


SEND_START = time(9, 0)
SEND_END = time(23, 59)


def in_allowed_time():
    now = datetime.now().time()
    return SEND_START <= now <= SEND_END


# Слать только в группы из текущей ссылки-папки: groups_joined.txt пишет
# make_folder_link.py — это ровно те группы, что попали в ссылку. False —
# слать во все группы, где состоит аккаунт.
ONLY_FOLDER_LINK_GROUPS = True
FOLDER_GROUPS_FILE = os.path.join(GROUPS_DIR, "groups_joined.txt")


async def get_joined_groups(client, account):
    """
    Список групп для отправки — группы/каналы, в которых сейчас состоит
    аккаунт; при ONLY_FOLDER_LINK_GROUPS — только те из них, что есть в
    текущей ссылке-папке (FOLDER_GROUPS_FILE), остальные просто молча
    пропускаются (аккаунт из них не выходит). Обычно вступление происходит
    через ссылку-папку (см. bulk_join_via_folder_link).
    """
    await ensure_connected(client, account)

    allowed = None
    if ONLY_FOLDER_LINK_GROUPS:
        folder_groups = load_groups(FOLDER_GROUPS_FILE)
        if not folder_groups:
            return []
        allowed = {g.rstrip("/").rsplit("/", 1)[-1].lower() for g in folder_groups}

    groups = []
    try:
        async for dialog in client.iter_dialogs():
            if not (dialog.is_group or dialog.is_channel):
                continue
            username = getattr(dialog.entity, "username", None)
            if username and (allowed is None or username.lower() in allowed):
                groups.append(f"https://t.me/{username}")
    except (UnauthorizedError, AuthKeyError):
        raise
    except Exception as e:
        log(account, "warning", f"⚠ Не удалось получить список диалогов: {e}")

    return groups


def get_group_join_times_file(account):
    return os.path.join(get_account_state_dir(account), "group_join_times.json")


def load_group_join_times(account):
    data = read_json_file(get_group_join_times_file(account), {})
    return data if isinstance(data, dict) else {}


# Сколько времени свежевступленная группа "отлёживается" перед первой
# отправкой в неё — вступление и мгновенный постинг сразу же в кучу групп
# это ровно тот паттерн, который антиспам-боты в группах ловят почти сразу.
GROUP_COOLDOWN_MINUTES = (20, 120)


def filter_ready_groups(account, groups):
    """
    Запоминает момент, когда группа впервые встретилась у аккаунта (обычно
    сразу после массового вступления по ссылке-папке), и не даёт слать в
    неё, пока не пройдёт случайная "отлёжка" (GROUP_COOLDOWN_MINUTES).
    Группы, которые уже были видны раньше, это не касается.
    """
    times = load_group_join_times(account)
    now = datetime.now().timestamp()

    changed = False
    for g in groups:
        if g not in times:
            times[g] = now
            changed = True
    if changed:
        atomic_write_json(get_group_join_times_file(account), times)

    ready = []
    for g in groups:
        cooldown = random.uniform(*GROUP_COOLDOWN_MINUTES) * 60
        if now - times.get(g, now) >= cooldown:
            ready.append(g)
    return ready


# ------------------- Отправка -------------------
class NoMessageTextError(Exception):
    pass


# Символы для невидимой вариативности — не видны при чтении, но каждый раз
# оказываются в разных местах, так что два отправленных сообщения никогда не
# совпадают побайтово, даже если текст в messages/*.txt не менялся.
INVISIBLE_CHARS = ["​", "‌", "⁠"]
INVISIBLE_CHARS_COUNT = (3, 6)

# {вариант1|вариант2|вариант3} в messages/*.txt — необязательный спинтакс:
# при каждой отправке случайно выбирается один из вариантов внутри {}.
# Если фигурных скобок в тексте нет — ничего не меняет.
SPINTAX_RE = re.compile(r"\{([^{}]+)\}")


def resolve_spintax(text):
    while True:
        match = SPINTAX_RE.search(text)
        if not match:
            return text
        options = match.group(1).split("|")
        text = text[:match.start()] + random.choice(options) + text[match.end():]


def inject_invisible_variation(text):
    positions = [i for i, ch in enumerate(text) if ch == " "]
    if not positions:
        return text
    n = min(len(positions), random.randint(*INVISIBLE_CHARS_COUNT))
    for pos in sorted(random.sample(positions, n), reverse=True):
        text = text[:pos] + random.choice(INVISIBLE_CHARS) + text[pos:]
    return text


# Кириллица -> визуально идентичная латиница. Подмена незаметна при чтении,
# но меняет байты текста (антидубликат) — на каждую отправку берётся
# только небольшая случайная часть вхождений, не все сразу.
HOMOGLYPH_MAP = {
    "а": "a", "е": "e", "о": "o", "р": "p", "с": "c", "у": "y", "х": "x",
    "А": "A", "В": "B", "Е": "E", "К": "K", "М": "M", "Н": "H", "О": "O",
    "Р": "P", "С": "C", "Т": "T", "Х": "X",
}
HOMOGLYPH_SHARE = 0.12  # доля подходящих букв, которая реально подменяется


def inject_homoglyphs(text):
    candidates = [i for i, ch in enumerate(text) if ch in HOMOGLYPH_MAP]
    if not candidates:
        return text
    n = max(1, round(len(candidates) * HOMOGLYPH_SHARE))
    chosen = set(random.sample(candidates, min(n, len(candidates))))
    return "".join(
        HOMOGLYPH_MAP[ch] if i in chosen else ch
        for i, ch in enumerate(text)
    )


# Категория — это два соседних блока: "ЗАГОЛОВОК:" и следующий блок,
# целиком состоящий из строк-пунктов "🔛 ...". Так оформлены категории
# товаров в messages/*.txt (заголовок и список разделены пустой строкой) —
# порядок категорий (и пунктов внутри) можно смело перемешивать, не трогая
# остальной текст (шапку/футер с адресом самовывоза и т.п.).
def shuffle_message_blocks(text):
    blocks = re.split(r"\n{2,}", text)

    group_starts = []
    i = 0
    while i < len(blocks) - 1:
        header = blocks[i].strip()
        items = [l for l in blocks[i + 1].split("\n") if l.strip()]
        if header.endswith(":") and items and all(l.strip().startswith("🔛") for l in items):
            group_starts.append(i)
            i += 2
        else:
            i += 1

    if len(group_starts) > 1:
        groups = [(blocks[i], blocks[i + 1]) for i in group_starts]
        random.shuffle(groups)
        for i, (header, items) in zip(group_starts, groups):
            blocks[i], blocks[i + 1] = header, items

    for i in group_starts:
        items = [l for l in blocks[i + 1].split("\n") if l.strip()]
        random.shuffle(items)
        blocks[i + 1] = "\n".join(items)

    # 1 или 2 пустые строки между блоками вместо всегда одинакового отступа
    return "".join(
        b + ("\n\n" if i == len(blocks) - 1 else "\n" * random.randint(2, 3))
        for i, b in enumerate(blocks)
    )


def randomize_message_text(text):
    """Делает сообщение уникальным при каждой отправке: спинтакс (если
    есть в тексте), перемешивание блоков-категорий и пунктов внутри них,
    гомоглифы и невидимые символы в случайных местах."""
    text = resolve_spintax(text)
    text = shuffle_message_blocks(text)
    text = inject_homoglyphs(text)
    text = inject_invisible_variation(text)
    return text


RANDOM_FORMATTING_CHANCE = 0.5


def _utf16_len(s):
    # offset/length в MessageEntity считаются в UTF-16 code units, а не в
    # питоновских символах — в тексте полно эмодзи вне BMP, которые в
    # обычном len() займут 1 символ, а в UTF-16 — 2 единицы.
    return len(s.encode("utf-16-le")) // 2


def build_random_formatting(text):
    """Иногда делает жирным или курсивом одно случайное слово — ещё один
    слой визуальных отличий между отправками, без изменения самого текста."""
    if random.random() > RANDOM_FORMATTING_CHANCE:
        return None
    words = list(re.finditer(r"\S+", text))
    if not words:
        return None
    m = random.choice(words)
    offset = _utf16_len(text[:m.start()])
    length = _utf16_len(m.group())
    entity_cls = random.choice([MessageEntityBold, MessageEntityItalic])
    return [entity_cls(offset=offset, length=length)]


# Реакции почти всегда входят в стандартный набор доступных в чате —
# риск ReactionInvalidError минимален, а на всякий случай он тут не критичен.
SAFE_REACTIONS = ["👍", "❤", "🔥", "😁", "👏"]


async def simulate_human_presence(client, group, account):
    """
    Иногда "читает" несколько последних сообщений в чате перед отправкой —
    как будто аккаунт зашёл посмотреть, а не сразу зарядил рекламу. Заодно
    отмечает чат прочитанным и может поставить реакцию на чьё-то сообщение —
    аккаунт, который только постит и никогда ни на что не реагирует, тоже
    выглядит ботом. Ошибки тут не критичны — это только имитация, не отправка.
    """
    if random.random() >= 0.4:
        return

    try:
        messages = await client.get_messages(group, limit=random.randint(3, 8))
        await asyncio.sleep(random.uniform(1.0, 3.0))
    except Exception as e:
        log(account, "warning", f"⚠ Не удалось «прочитать» {group} перед отправкой: {e}")
        return

    try:
        await client.send_read_acknowledge(group)
    except Exception:
        pass

    others = [m for m in messages if m and not m.out]
    if others and random.random() < 0.3:
        try:
            target = random.choice(others)
            await client(SendReactionRequest(
                peer=group,
                msg_id=target.id,
                reaction=[ReactionEmoji(emoticon=random.choice(SAFE_REACTIONS))],
            ))
        except Exception:
            pass


async def _send_forward(client, group, account, order_day):
    text = load_message_text(account)
    if not text:
        raise NoMessageTextError(get_message_file_path(account))

    if not CLIENT_NAME and re.search(r"\*\*.+?\*\*", text):
        # В готовом посте main сохраняем авторский текст и выделения.
        full_text, entities = markdown.parse(text)
    else:
        full_text = randomize_message_text(text) + "\n\n" + random.choice(ENDING_PHRASES)
        entities = build_random_formatting(full_text)

    await simulate_human_presence(client, group, account)

    async with client.action(group, "typing"):
        await asyncio.sleep(random.uniform(2.0, 6.0))

    if datetime.now().date() != order_day:
        return False
    await client.send_message(group, full_text, formatting_entities=entities)
    return True


async def safe_send(client, account, group, order_day):
    try:
        if not await _send_forward(client, group, account, order_day):
            return "day_changed"
        log(account, "info", f"✅ отправлено: {group}")

        append_send_log(account, group)

        return "success"

    except NoMessageTextError as e:
        log(account, "warning", f"❗ Нет текста для рассылки (проверь {e}) — {group} пропущена")
        return "no_message"

    except FloodWaitError as e:
        wait = min(e.seconds, max_flood_wait)
        log(account, "warning", f"⚠ FloodWait {e.seconds}s → ждём {wait}s")

        if e.seconds < 300:
            await asyncio.sleep(wait)
        else:
            await asyncio.sleep(rehab_after_long_flood)

        return "flood"

    except ChatWriteForbiddenError:
        log(account, "error", f"🚫 Нет прав писать в: {group}")

        return "forbidden"

    except (UnauthorizedError, AuthKeyError):
        # Аккаунт мёртв/забанен — это не ошибка конкретной группы, поднимаем выше
        raise

    except RPCError as e:
        log(account, "error", f"⚠ RPC ошибка в {group}: {e.__class__.__name__}: {e}")
        return "forbidden"

    except Exception as e:
        log(account, "error", f"❗ Ошибка в {group}: {repr(e)}")

        return "error"



def compute_evening_stats():
    """
    Общий итог по всей рассылке за сегодня, считается из уже сохранённых
    send_logs/*.txt (каждая строка там — один успешно отправленный аккаунтом
    группе месседж, см. append_send_log): сколько сообщений отправлено всего
    и сколько аккаунтов "рабочие" — отправили сегодня больше 1 сообщения.
    """
    total_sent = 0
    working_accounts = 0
    for acc in ACCOUNTS:
        report_path = get_daily_report_path(acc)
        if not os.path.exists(report_path):
            continue
        with open(report_path, "r", encoding="utf-8") as f:
            sent_today = sum(1 for line in f if line.strip())
        total_sent += sent_today
        if sent_today > 1:
            working_accounts += 1
    return total_sent, working_accounts


EVENING_SUMMARY_SEND_TIMEOUT = 60  # сек на каждый запрос, чтобы зависший аккаунт не блокировал остальные


async def ensure_joined_report_chat(client):
    """Вступает в чат для итоговых отчётов (REPORT_CHAT_LINK), если ещё не
    состоим — по приватной инвайт-ссылке, так же как groups.txt (см.
    extract_invite_hash/_do_join)."""
    try:
        await _do_join(client, REPORT_CHAT_LINK)
    except UserAlreadyParticipantError:
        pass


def other_report_links():
    for name, directory in client_directories():
        if name == CLIENT_NAME:
            continue
        if not name:
            if DEFAULT_REPORT_CHAT_LINK:
                yield DEFAULT_REPORT_CHAT_LINK
            continue
        try:
            _, link, _ = read_client_settings(directory)
        except (OSError, ValueError):
            continue
        yield link


async def get_report_chat(client):
    global REPORT_CHAT_ID
    try:
        chat = await client.get_entity(REPORT_CHAT_LINK)
    except ValueError:
        await ensure_joined_report_chat(client)
        chat = await client.get_entity(REPORT_CHAT_LINK)
    chat_id = utils.get_peer_id(chat)
    if REPORT_CHAT_ID != chat_id:
        for link in other_report_links():
            if link == REPORT_CHAT_LINK:
                continue
            try:
                other_chat = await client.get_entity(link)
            except (ValueError, InviteHashExpiredError, InviteHashInvalidError):
                continue
            if utils.get_peer_id(other_chat) == chat_id:
                raise ValueError("Разные ссылки ведут в один чат отчётов. Для общей группы укажите одинаковую ссылку.")
        REPORT_CHAT_ID = chat_id
    return chat


async def send_evening_summary():
    """
    Пишет в REPORT_CHAT_LINK один общий итог по всей рассылке за сегодня —
    сколько сообщений отправлено и сколько аккаунтов ещё рабочие. Шлёт первый
    подключённый аккаунт, у которого получилось; аккаунты, помеченные на
    удаление, пробуем последними — они ещё подключены и могут быть забанены
    только в группах с рекламой, а не в чате отчётов.
    """
    total_sent, working_accounts = compute_evening_stats()
    # Знаменатель — аккаунты, которые сейчас есть (ACCOUNTS живой: новые сессии
    # добавляет session_watcher, удалённые убирает forget_account), без тех,
    # что только что помечены на удаление за 0 сообщений.
    alive = sum(1 for a in ACCOUNTS if a["session_name"] not in PENDING_REMOVAL)
    text = (
        f"{REPORT_LABEL} 📊 Итоги за {datetime.now().strftime('%Y-%m-%d')}\n"
        f"✅ Отправлено сообщений: {total_sent}\n"
        f"👤 Рабочих аккаунтов: {working_accounts}/{alive}"
    )

    candidates = sorted(CONNECTED_CLIENTS.items(), key=lambda item: item[0] in PENDING_REMOVAL)
    for session_name, client in candidates:
        if not client.is_connected():
            continue
        try:
            chat = await asyncio.wait_for(get_report_chat(client), EVENING_SUMMARY_SEND_TIMEOUT)
            await asyncio.wait_for(client.send_message(chat, text), EVENING_SUMMARY_SEND_TIMEOUT)
        except Exception as e:
            logging.warning(f"[{session_name}] ⚠ Не удалось отправить итоговый отчёт: {e!r} — пробуем следующий аккаунт")
            continue
        logging.info(f"[{session_name}] 📩 Итоговый отчёт отправлен в чат отчётов")
        return True

    logging.error("❗ Итоговый отчёт не отправлен: ни один подключённый аккаунт не смог написать в чат отчётов")
    return False


REPORT_TOPICS = ReportTopics(os.path.join(BASE_DIR, "report_topics.sqlite3"), label=REPORT_LABEL)
MONITOR = ProfileMonitor(REPORT_LABEL, REPORT_TOPICS, send_proxy_alert)


async def send_daily_report(account, client):
        while True:
            now = datetime.now()
            target = now.replace(hour=23, minute=25, second=0, microsecond=0)

            if now > target:
                target += timedelta(days=1)

            precheck_time = target - timedelta(minutes=2)
            wait_seconds = (precheck_time - now).total_seconds()
            await asyncio.sleep(max(0, wait_seconds))

            # 📩 За 2 минуты до отчёта проверяем спам-статус в SpamBot
            if ENABLE_SPAMBOT_CHECK:
                try:
                    await client.send_message("SpamBot", "/start")
                    log(account, "info", "📨 Отправлен /start в SpamBot перед ежедневным отчётом")
                except (UnauthorizedError, AuthKeyError) as e:
                    await stop_account(client, account, e)
                    return
                except Exception as e:
                    log(account, "warning", f"⚠ Не удалось написать в SpamBot перед отчётом: {e}")

            await asyncio.sleep(max(0, (target - datetime.now()).total_seconds()))

            # Если за весь день не было НИ ОДНОГО успешного сообщения —
            # аккаунт, скорее всего, мёртв/забанен во всех группах. Помечаем
            # на удаление (реально удалит и освободит прокси главный цикл —
            # см. PENDING_REMOVAL в account_sender). В первый день аккаунта
            # не проверяем — он мог просто не успеть до 23:25.
            # Не судим аккаунт за 0 отправок, если сегодня у него не работал
            # прокси или он сейчас не на связи: виноват прокси/сеть, а не
            # сессия (напрямую, без прокси, аккаунты не подключаются).
            if PROXY_TROUBLE_DAY.get(account["session_name"]) == datetime.now().date() or not client.is_connected():
                log(account, "warning", "⚠ Проверку «0 отправок за день» пропускаем: сегодня были проблемы с прокси/связью")
                continue
            if not os.path.exists(get_first_day_file(account)):
                continue
            if get_account_first_day(account) != datetime.now().date():
                report_path = get_daily_report_path(account)
                sent_today = 0
                if os.path.exists(report_path):
                    with open(report_path, "r", encoding="utf-8") as f:
                        sent_today = sum(1 for line in f if line.strip())
                if sent_today == 0:
                    log(account, "error", "☠ Ни одного сообщения не отправлено за сегодня — аккаунт будет удалён")
                    PENDING_REMOVAL.add(account["session_name"])
                    return


async def evening_summary_watcher():
    """
    Раз в день шлёт общий итог (см. send_evening_summary). Это отдельная задача,
    не привязанная к конкретному аккаунту, чтобы отчёт не пропадал вместе с
    забаненным аккаунтом. Запускается на 30 секунд позже проверок в
    send_daily_report, чтобы PENDING_REMOVAL на этот момент был уже заполнен.
    """
    while True:
        now = datetime.now()
        target = now.replace(hour=23, minute=25, second=30, microsecond=0)
        if now > target:
            target += timedelta(days=1)
        await asyncio.sleep(max(0, (target - now).total_seconds()))

        try:
            await send_evening_summary()
        except Exception as e:
            logging.error(f"❗ Не удалось отправить итоговый отчёт: {e!r}")


def get_used_proxies():
    """proxy_line -> [session_name, ...] — только прокси из proxies.txt, за
    которыми сейчас закреплена хотя бы одна сессия (proxy_bindings.json
    читается заново, т.к. мёртвые сессии освобождают прокси на ходу)."""
    proxy_set = set(load_proxies(PROXIES_FILE))
    used = {}
    with proxy_bindings_lock():
        bindings = load_proxy_bindings(PROXY_BINDINGS_FILE)
    for key, line in bindings.items():
        prefix, _, session_name = key.rpartition("/")
        if prefix == CLIENT_NAME and line in proxy_set:
            used.setdefault(line, []).append(session_name)
    return used


def fetch_proxyline_proxies():
    """Все прокси аккаунта Proxyline (с проходом по страницам ответа).
    Блокирующий HTTP — вызывать через asyncio.to_thread."""
    url = PROXYLINE_API_URL + "?" + urllib.parse.urlencode({"api_key": PROXYLINE_API_KEY, "limit": 2000})
    entries = []
    while url:
        request = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(request, timeout=30) as resp:
            data = json.load(resp)
        if isinstance(data, list):
            entries.extend(data)
            break
        entries.extend(data.get("results") or [])
        url = data.get("next")
    return entries


def parse_proxyline_date(value):
    """date_end из Proxyline -> naive datetime в локальном времени (или None)."""
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is not None:
        dt = dt.astimezone().replace(tzinfo=None)
    return dt


def find_proxyline_entry(proxy, entries):
    """Ищет прокси из proxies.txt среди прокси Proxyline: по IP, а если
    записей с этим IP несколько — по порту (http/socks5), из оставшихся
    берётся та, что заканчивается позже всех (продлённая)."""
    same_ip = [e for e in entries if str(e.get("ip")) == proxy["addr"]]

    def ports(e):
        result = set()
        for key in ("port_http", "port_socks5", "port"):
            try:
                result.add(int(e.get(key)))
            except (TypeError, ValueError):
                pass
        return result

    same_port = [e for e in same_ip if proxy["port"] in ports(e)]
    candidates = same_port or same_ip
    if not candidates:
        return None
    return max(candidates, key=lambda e: parse_proxyline_date(e.get("date_end")) or datetime.min)


async def send_to_report_chat(text):
    """Шлёт сообщение в REPORT_CHAT_LINK через первый же подключённый аккаунт,
    у которого получилось. False — не получилось ни у кого."""
    for session_name, client in list(CONNECTED_CLIENTS.items()):
        if not client.is_connected():
            continue
        try:
            chat = await get_report_chat(client)
            await client.send_message(chat, f"{REPORT_LABEL} {text}")
            return True
        except Exception as e:
            logging.warning(f"[{session_name}] ⚠ Не удалось написать в чат отчётов: {e!r} — пробуем другой аккаунт")
            continue
    logging.error(f"❗ Сообщение в чат отчётов не отправлено ни через один аккаунт: {text[:200]}")
    return False


async def check_proxy_expiry():
    used = get_used_proxies()
    if not used:
        return

    entries = await asyncio.to_thread(fetch_proxyline_proxies)
    notified = load_proxy_bindings(PROXY_EXPIRY_NOTIFIED_FILE)
    now = datetime.now()

    for line in used:
        proxy = parse_proxy_line(line)
        if not proxy:
            continue
        label = f"{proxy['addr']}:{proxy['port']}"

        entry = find_proxyline_entry(proxy, entries)
        if entry is None:
            logging.warning(f"⚠ Прокси {label} не найден в Proxyline — срок окончания не проверить")
            continue
        date_end_raw = str(entry.get("date_end") or "")
        date_end = parse_proxyline_date(date_end_raw)
        if date_end is None:
            logging.warning(f"⚠ Прокси {label}: не удалось разобрать date_end={date_end_raw!r} из Proxyline")
            continue

        # Что уже отправлено про этот срок. Старый формат файла — строка
        # date_end (тогда было одно предупреждение «за сутки»). После
        # продления date_end меняется — и всё предупреждается заново.
        record = notified.get(line)
        if isinstance(record, str):
            record = {"date_end": record, "stages": ["3d", "1d"]}
        if not isinstance(record, dict) or record.get("date_end") != date_end_raw:
            record = {"date_end": date_end_raw, "stages": []}

        left = date_end - now
        due = [stage for stage, before in PROXY_EXPIRY_STAGES if left <= before]
        if not due or due[-1] in record["stages"]:
            continue
        stage = due[-1]  # самый срочный из наступивших

        accounts = ", ".join(used[line]) or "—"
        if stage == "expired":
            head = "⛔ Прокси ЗАКОНЧИЛСЯ — аккаунты на нём стоят (без прокси не подключаемся)"
        elif stage == "1d":
            head = "⏰ Прокси заканчивается меньше чем через сутки"
        else:
            head = f"⏰ Прокси заканчивается через {left.days} дн."
        text = (
            f"{head}\n"
            f"🌐 {label}\n"
            f"📅 Окончание: {date_end.strftime('%Y-%m-%d %H:%M')}\n"
            f"👤 Аккаунты: {accounts}\n"
            f"Продли в Proxyline или замени строку в proxies.txt."
        )
        if await send_proxy_alert(text):
            logging.info(f"📩 Предупреждение об окончании прокси {label} ({stage}) отправлено через бота")
            done = [s for s, _ in PROXY_EXPIRY_STAGES]
            record["stages"] = done[: done.index(stage) + 1]
            notified[line] = record
            save_proxy_bindings(PROXY_EXPIRY_NOTIFIED_FILE, notified)
        else:
            logging.error(f"⚠ Не удалось отправить предупреждение об окончании прокси {label} через бота — повторим при следующей проверке")


async def proxy_expiry_watcher():
    if not PROXYLINE_API_KEY:
        logging.warning("PROXYLINE_API_KEY не задан — проверка срока прокси Proxyline выключена")
        return
    # Даём первым аккаунтам подключиться — слать предупреждение больше не через кого.
    await asyncio.sleep(120)
    while True:
        try:
            await check_proxy_expiry()
        except Exception as e:
            logging.error(f"❗ Проверка срока прокси Proxyline не удалась: {e!r}")
        await asyncio.sleep(PROXY_EXPIRY_CHECK_INTERVAL)


PROXY_TYPES = {
    "socks5": socks.SOCKS5,
    "socks4": socks.SOCKS4,
    "http": socks.HTTP,
}


def build_proxy(account):
    """
    Собирает proxy-кортеж для TelegramClient из account["proxy"]. Формат:
        "proxy": {
            "type": "socks5",      # socks5 / socks4 / http, по умолчанию socks5
            "addr": "1.2.3.4",
            "port": 1080,
            "username": "user",    # необязательно
            "password": "pass",    # необязательно
            "rdns": True,          # необязательно, по умолчанию True
        }
    Если поля "proxy" нет — аккаунт работает без прокси, как раньше.
    """
    proxy = account.get("proxy")
    if not proxy:
        return None

    proxy_type = PROXY_TYPES.get(str(proxy.get("type", "socks5")).lower())
    if proxy_type is None:
        logging.error(f"{account['session_name']}: неизвестный тип прокси '{proxy.get('type')}' (ожидается socks5/socks4/http)")
        return None

    return (
        proxy_type,
        proxy["addr"],
        proxy["port"],
        proxy.get("rdns", True),
        proxy.get("username"),
        proxy.get("password"),
    )


def get_session_path(account):
    return os.path.join(SESSIONS_DIR, f"{account['session_name']}.session")


async def disconnect_session_client(client):
    """Дожидается закрытия сессии перед освобождением её блокировки."""
    disconnect = asyncio.ensure_future(client.disconnect())
    try:
        await asyncio.shield(disconnect)
    except asyncio.CancelledError:
        await disconnect
        raise


async def connect_client(account):
    """
    Подключается к Telegram ТОЛЬКО через прокси аккаунта. Напрямую (со своего
    IP) аккаунты не подключаются никогда: нет прокси — NoProxyError, прокси не
    пропускает в Telegram — ProxyDownError; аккаунт ждёт, пока прокси продлят
    или заменят в proxies.txt.
    """
    proxy = build_proxy(account)
    if proxy is None:
        raise NoProxyError("за аккаунтом не закреплён рабочий прокси")
    session_path = get_session_path(account)
    if not os.path.isfile(session_path):
        raise FileNotFoundError(f"Файл сессии не найден: {session_path}")
    client = TelegramClient(session_path, account["api_id"], account["api_hash"], proxy=proxy)

    try:
        await asyncio.wait_for(client.connect(), timeout=30)
        return client
    except (UnauthorizedError, AuthKeyError, asyncio.CancelledError):
        try:
            await disconnect_session_client(client)
        except Exception:
            pass
        raise
    except Exception as e:
        try:
            await disconnect_session_client(client)
        except Exception:
            pass
        # Таймаут через прокси бывает и у мёртвой сессии (Telegram молча
        # игнорирует её ключ). Отличаем: сам прокси до Telegram пускает?
        if not await proxy_is_working(account, client):
            raise ProxyDownError(proxy_label(account), describe_error(e)) from e
        raise


class NoProxyError(Exception):
    """За аккаунтом нет прокси — без прокси не подключаемся."""


class ProxyDownError(Exception):
    """Прокси аккаунта не пропускает в Telegram (закончился/умер)."""

    def __init__(self, label, error):
        self.label = label
        self.error = error
        super().__init__(f"прокси {label} не пропускает в Telegram ({error})")


def describe_error(e):
    """Тип + текст ошибки. У таймаута текста нет — раньше в логе было «()»."""
    text = str(e)
    return f"{type(e).__name__}: {text}" if text else type(e).__name__


# ------------------- Состояние прокси -------------------
PROXY_PROBE_TIMEOUT = 15            # сек на проверку «пускает ли прокси до Telegram»
PROXY_RETRY_DELAY = 5 * 60          # сек между попытками, пока прокси не работает
PROXY_ALERT_REPEAT = 6 * 3600       # не чаще раза в столько сек про один и тот же прокси
DEFAULT_DC_ADDRESS = ("91.108.56.130", 443)  # DC5 — на нём все текущие сессии
PROXY_ALERTED_AT = {}               # ключ прокси -> loop.time() последнего предупреждения
PROXY_TROUBLE_DAY = {}              # session_name -> дата, когда у аккаунта не работал прокси


def proxy_label(account):
    proxy = account.get("proxy") or {}
    return f"{proxy.get('addr')}:{proxy.get('port')}" if proxy else "нет прокси"


async def proxy_is_working(account, client=None):
    """Пускает ли прокси аккаунта до его дата-центра Telegram (простое TCP-
    соединение через SOCKS, без Telegram-протокола). Нет прокси — False."""
    proxy = build_proxy(account)
    if proxy is None:
        return False
    addr, port = DEFAULT_DC_ADDRESS
    try:
        if client is not None and client.session.server_address:
            addr, port = client.session.server_address, client.session.port
    except Exception:
        pass

    def probe():
        s = socks.socksocket()
        try:
            s.set_proxy(*proxy)
            s.settimeout(PROXY_PROBE_TIMEOUT)
            s.connect((addr, port))
            return True
        except Exception:
            return False
        finally:
            s.close()

    return await asyncio.to_thread(probe)


def accounts_on_proxy(label):
    return [a["session_name"] for a in ACCOUNTS if proxy_label(a) == label]


def report_proxy_problem(account, details):
    """Отмечает, что у аккаунта сегодня не работал прокси (см. правило «0
    отправок» в send_daily_report), и предупреждает владельца — не чаще раза
    в PROXY_ALERT_REPEAT на один прокси."""
    PROXY_TROUBLE_DAY[account["session_name"]] = datetime.now().date()
    label = proxy_label(account)
    key = label if account.get("proxy") else f"нет прокси:{account['session_name']}"
    now = asyncio.get_running_loop().time()
    last = PROXY_ALERTED_AT.get(key)
    if last is not None and now - last < PROXY_ALERT_REPEAT:
        return
    PROXY_ALERTED_AT[key] = now
    if account.get("proxy"):
        text = (
            f"🚫 Прокси {label} не пускает в Telegram ({details}).\n"
            f"Аккаунты на нём стоят (без прокси не подключаемся): {', '.join(accounts_on_proxy(label))}\n"
            f"Продли прокси или замени его строку в proxies.txt — подхватится без перезапуска."
        )
    else:
        text = (
            f"🚫 Для {account['session_name']} нет свободного прокси ({details}) — аккаунт стоит.\n"
            f"Добавь прокси в proxies.txt — подхватится без перезапуска."
        )
    spawn(send_proxy_alert(text), f"предупреждение о прокси {label}")


def refresh_account_proxy(account):
    """Перечитывает proxies.txt и proxy_bindings.json: если строку прокси
    заменили (старый закончился), аккаунт получает новый. True — прокси
    аккаунта поменялся."""
    names = set(discover_sessions(SESSIONS_DIR)) | {a["session_name"] for a in ACCOUNTS}
    names.add(account["session_name"])
    bindings = assign_shared_proxies(sorted(names))
    line = bindings.get(proxy_binding_key(account["session_name"]))
    new_proxy = parse_proxy_line(line) if line else None
    changed = new_proxy != account.get("proxy")
    account["proxy"] = new_proxy
    if changed:
        log(account, "info", f"🔁 Прокси аккаунта теперь: {proxy_label(account)}")
    return changed


# client.is_connected() иногда лжёт: TCP-сокет формально открыт, а прокси
# уже не отвечает — обычный await в таком случае виснет навечно, без единой
# ошибки в логе (отсюда и "бот зависает и ничего не делает"). Оборачиваем
# такие операции таймаутом и рвём соединение явно при таймауте, чтобы
# следующий ensure_connected точно переподключился заново, а не повторил
# тот же зависший сокет.
NETWORK_TIMEOUT_SECONDS = 120


async def run_with_timeout(client, account, coro, description, timeout=NETWORK_TIMEOUT_SECONDS):
    try:
        result = await asyncio.wait_for(coro, timeout=timeout)
        if result != "error":
            MONITOR.heartbeat(account["session_name"])
        return result
    except asyncio.TimeoutError:
        log(account, "warning", f"⏱ Таймаут ({timeout}с): {description} — обрываем соединение и пробуем заново")
        try:
            await client.disconnect()
        except Exception:
            pass
        raise


async def ensure_connected(client, account):
    """
    Telethon может отвалиться от Telegram (сеть/прокси моргнули) и не суметь
    сам переподключиться — тогда каждый следующий запрос падает с
    ConnectionError('Cannot send requests while disconnected'), и код вхолостую
    перебирает с этой ошибкой все оставшиеся группы. Вместо этого ждём и
    пробуем переподключиться на месте.
    """
    if client.is_connected():
        return
    log(account, "warning", "🔌 Соединение с Telegram потеряно — пробуем переподключиться")
    attempts = 0
    alerted = False
    while not client.is_connected():
        try:
            await asyncio.wait_for(client.connect(), timeout=30)
        except (UnauthorizedError, AuthKeyError):
            raise
        except asyncio.TimeoutError:
            log(account, "warning", "⏱ Таймаут переподключения (30с)")
        except Exception as e:
            log(account, "warning", f"⚠ Не удалось переподключиться: {e}")
        if not client.is_connected():
            attempts += 1
            # После нескольких неудачных попыток подряд (~45 сек) — это уже
            # не разовый сетевой глюк: проверяем сам прокси и, если он не
            # пускает в Telegram, предупреждаем (один раз за этот обрыв).
            if attempts % 3 == 0 and not alerted:
                if not await proxy_is_working(account, client):
                    alerted = True
                    report_proxy_problem(account, f"переподключение не удаётся {attempts * 15}+ сек")
            # Раз в ~5 минут смотрим, не заменили ли прокси в proxies.txt —
            # тогда переподключаемся уже через новый (без перезапуска).
            if attempts % 20 == 0:
                try:
                    if refresh_account_proxy(account) and account.get("proxy"):
                        client.set_proxy(build_proxy(account))
                        alerted = False
                except Exception as e:
                    log(account, "warning", f"⚠ Не удалось перечитать прокси: {e!r}")
            await asyncio.sleep(15)
    log(account, "info", "🔌 Соединение восстановлено")


# Проверка связи на «отдыхе» (ожидание своей очереди при старте, остаток
# часового цикла, ночь вне in_allowed_time, пауза без групп, суточный лимит
# прогрева). Аккаунт на отдыхе всё равно должен отвечать на личку автоответом,
# а для этого соединение обязано быть живым — иначе молча умерший сокет или
# прокси остаётся незамеченным до самого следующего цикла (ночью — до 9 часов).
KEEPALIVE_INTERVAL = 60      # сек между проверками связи
KEEPALIVE_PING_TIMEOUT = 30  # сек на ответ сервера, дальше соединение считаем зависшим


async def keepalive_check(client, account):
    """
    Одна проверка связи на отдыхе: если Telethon отвалился (прокси моргнул,
    сокет завис и был оборван по таймауту) — переподключаем на месте, иначе
    «пингуем» сервер, чтобы поймать «молчаливо» зависшее соединение, которое
    is_connected() считает живым (см. комментарий у run_with_timeout).
    UnauthorizedError/AuthKeyError пробрасываются наверх — вызывающий код
    останавливает аккаунт. Остальные сбои не роняют отдых: следующая проверка
    попробует ещё раз.
    """
    reconnected = not client.is_connected()
    await ensure_connected(client, account)
    try:
        if reconnected:
            # Пока нас не было, сессию могли отозвать/заблокировать — узнаём это
            # сразу, а не гоняем бессмысленный переподключаться-падать цикл.
            await run_with_timeout(
                client, account, client.get_me(),
                "проверка сессии после переподключения", timeout=KEEPALIVE_PING_TIMEOUT,
            )
        else:
            await run_with_timeout(
                client, account, client(PingRequest(ping_id=random.getrandbits(62))),
                "проверка связи на отдыхе", timeout=KEEPALIVE_PING_TIMEOUT,
            )
    except asyncio.TimeoutError:
        # run_with_timeout уже оборвал соединение — следующая проверка
        # увидит это в is_connected() и переподключит.
        pass
    except (UnauthorizedError, AuthKeyError):
        raise
    except Exception as e:
        log(account, "warning", f"⚠ Проверка связи на отдыхе не удалась: {e!r}")


async def rest_with_keepalive(client, account, seconds):
    """
    Вместо слепого asyncio.sleep(seconds): ждёт то же время, но кусками по
    KEEPALIVE_INTERVAL, и после каждого куска проверяет связь (keepalive_check).
    UnauthorizedError/AuthKeyError пробрасываются — вызывающий код
    останавливает аккаунт.
    """
    loop = asyncio.get_running_loop()
    deadline = loop.time() + max(0.0, seconds)
    while True:
        remaining = deadline - loop.time()
        if remaining <= 0:
            return
        await asyncio.sleep(min(KEEPALIVE_INTERVAL, remaining))
        # В самом конце отдыха не проверяем: следом идёт работа, а она сама
        # начинается с ensure_connected.
        if deadline - loop.time() > 0:
            await keepalive_check(client, account)


async def enforce_send_cap(client, account, first_day):
    """
    Прогрев: если суточный лимит отправок уже выбран — ждём начала
    следующих суток вместо того, чтобы слать дальше сверх лимита.
    """
    limit = get_warmup_limit(first_day, WARMUP_SEND_LIMITS)
    if limit is None:
        return

    while load_warmup_activity(account)["sends"] >= limit:
        now = datetime.now()
        next_day = (now + timedelta(days=1)).replace(hour=0, minute=1, second=0, microsecond=0)
        wait = max(60, (next_day - now).total_seconds())
        log(account, "info", f"🌙 Суточный лимит прогрева ({limit} сообщений/день) достигнут — ждём до {next_day.strftime('%Y-%m-%d %H:%M')}")
        await rest_with_keepalive(client, account, min(wait, 3600))


def is_lurk_only_day(first_day):
    """Самый первый календарный день аккаунта — только просмотр, совсем без
    рекламы: вступление в кучу групп и мгновенный постинг в них же в тот же
    день — самый заметный для антиспам-ботов паттерн из всех."""
    return (datetime.now().date() - first_day).days == 0


SKIP_GROUP_CHANCE = 0.12  # иногда просто пропустить группу в этом цикле, без причины


async def _process_group(client, account, first_day, group, stats, order_day):
    """
    Отправка в одну группу со всеми «человеческими» паузами и учётом
    статистики. UnauthorizedError/AuthKeyError пробрасываются наверх —
    их обрабатывает вызывающий код (останавливает аккаунт).
    """
    # Ночной отдых (вне in_allowed_time): решение «пора работать» принимаем,
    # как и раньше, раз в 10 минут, но все эти 10 минут следим за связью.
    while datetime.now().date() == order_day and not in_allowed_time():
        await rest_with_keepalive(client, account, 600)
    if datetime.now().date() != order_day:
        return

    await ensure_connected(client, account)
    if datetime.now().date() != order_day:
        return

    if FIRST_DAY_VIEW_ONLY and is_lurk_only_day(first_day):
        await simulate_human_presence(client, group, account)
        MONITOR.heartbeat(account["session_name"])
        log(account, "info", f"👀 Первый день аккаунта — только просмотр, без рекламы: {group}")
        await asyncio.sleep(random.uniform(5.0, 20.0))
        stats["lurk"] = stats.get("lurk", 0) + 1
        return "lurk"

    if random.random() < SKIP_GROUP_CHANCE:
        logging.info(f"⏭ Пропускаем {group} в этом цикле просто так")
        stats["skipped"] = stats.get("skipped", 0) + 1
        return "skipped"

    await enforce_send_cap(client, account, first_day)
    if datetime.now().date() != order_day:
        return

    mode = effective_send_mode(first_day)
    # Таймаут — только вокруг самой сетевой отправки. Паузы ниже (между
    # сообщениями, "человеческие") — намеренно долгие (до 120+ сек с учётом
    # прогрева), их нельзя накрывать тем же таймаутом, иначе он обрывает
    # соединение прямо посреди законного ожидания и паузы перестают работать.
    try:
        result = await run_with_timeout(
            client, account, safe_send(client, account, group, order_day=order_day), f"отправка в {group}"
        )
    except asyncio.TimeoutError:
        result = "error"

    if result == "day_changed":
        return
    if result == "success":
        bump_warmup_activity(account, "sends")
        if mode == "burst":
            pause = random.uniform(*BURST_PAUSE_RANGE)
        else:
            pause = random.uniform(min_pause_between_msgs, max_pause_between_msgs)
            pause *= get_warmup_multiplier(first_day)
        next_send_time = datetime.now() + timedelta(seconds=pause)
        logging.info(f"Следующее сообщение будет отправлено примерно в {next_send_time.strftime('%H:%M:%S')}")
        await rest_with_keepalive(client, account, pause)
    else:
        await asyncio.sleep(10)
        logging.info(f"⏩ Ошибка ({result}) → сразу переходим к следующей группе")

    stats[result] = stats.get(result, 0) + 1

    if mode != "burst" and random.random() < 0.15:
        human_pause = random.uniform(*human_pause_range)
        human_pause *= get_warmup_multiplier(first_day)
        next_human_time = datetime.now() + timedelta(seconds=human_pause)
        logging.info(
            f"🕒 Человеческая пауза {human_pause:.1f}s, следующее сообщение ≈ {next_human_time.strftime('%H:%M:%S')}"
        )
        await rest_with_keepalive(client, account, human_pause)

    return result


# ------------------- Подключение с повторами -------------------
# Сессия, которая не отвечает при подключении, хотя её прокси до Telegram
# пускает и другие аккаунты на связи, — почти наверняка мёртвая (Telegram
# молча игнорирует её ключ). После стольких таких попыток подряд она уходит в
# sessions_dead/ и освобождает прокси. Если не работает сам прокси или на
# связи нет вообще никого — виноват прокси/сеть: такие попытки не считаются.
DEAD_SESSION_CONNECT_FAILURES = 3
CONNECT_RETRY_DELAY = 15 * 60  # сек между попытками подключиться заново


def get_connect_failures_file(account):
    return os.path.join(get_account_state_dir(account), "connect_failures.json")


def bump_connect_failures(account):
    f = get_connect_failures_file(account)
    data = read_json_file(f, {})
    count = (data.get("count", 0) if isinstance(data, dict) else 0) + 1
    atomic_write_json(f, {"count": count, "last": datetime.now().strftime("%Y-%m-%d %H:%M:%S")})
    return count


def reset_connect_failures(account):
    try:
        os.remove(get_connect_failures_file(account))
    except FileNotFoundError:
        pass


async def connect_with_retries(account):
    """Подключает аккаунт; при сбое повторяет каждые CONNECT_RETRY_DELAY, а
    явно мёртвую сессию переносит в sessions_dead/. None — аккаунт не запущен."""
    name = account["session_name"]
    while True:
        if not os.path.isfile(get_session_path(account)):
            # Файл убрали руками, пока мы ждали повтора — TelegramClient иначе
            # молча создал бы на его месте новую пустую сессию.
            log(account, "warning", "⚠ Файл сессии исчез из sessions/ — аккаунт не запускаем")
            forget_account(account)
            return None
        try:
            refresh_account_proxy(account)
        except Exception as e:
            log(account, "warning", f"⚠ Не удалось перечитать прокси: {e!r}")
        try:
            client = await connect_client(account)
        except FileNotFoundError:
            log(account, "warning", "⚠ Файл сессии исчез из sessions/ — аккаунт не запускаем")
            forget_account(account)
            return None
        except (UnauthorizedError, AuthKeyError) as e:
            log(account, "error", f"☠ Аккаунт мёртв/забанен ({e.__class__.__name__}: {e}) — останавливаем этот аккаунт")
            return None
        except (NoProxyError, ProxyDownError) as e:
            log(account, "warning",
                f"🚫 Не подключаемся: {e}. Без прокси не подключаемся — "
                f"повтор через {PROXY_RETRY_DELAY // 60} мин")
            report_proxy_problem(account, getattr(e, "error", str(e)))
            await asyncio.sleep(PROXY_RETRY_DELAY)
            continue
        except Exception as e:
            reason = describe_error(e)
            others_online = any(
                n != name and c.is_connected() for n, c in list(CONNECTED_CLIENTS.items())
            )
            if not others_online:
                log(account, "warning",
                    f"⚠ Не удалось подключиться ({reason}), но и других аккаунтов на связи нет — "
                    f"похоже на сеть, а не на сессию; повтор через {CONNECT_RETRY_DELAY // 60} мин")
            else:
                failures = bump_connect_failures(account)
                if failures >= DEAD_SESSION_CONNECT_FAILURES:
                    quarantine_session(
                        account,
                        f"не отвечает при подключении {failures} раз подряд, хотя её прокси работает "
                        f"и другие аккаунты на связи ({reason})",
                    )
                    return None
                log(account, "error",
                    f"❗ Сессия не отвечает ({reason}), хотя её прокси работает и другие аккаунты "
                    f"на связи — попытка {failures} из {DEAD_SESSION_CONNECT_FAILURES}, "
                    f"повтор через {CONNECT_RETRY_DELAY // 60} мин")
            await asyncio.sleep(CONNECT_RETRY_DELAY)
            continue
        try:
            reset_connect_failures(account)
        except OSError as e:
            log(account, "warning", f"⚠ Не удалось сбросить счётчик ошибок подключения: {e}")
        return client


# ------------------- Новые сессии без перезапуска -------------------
SESSION_RESCAN_INTERVAL = 300  # сек: как часто смотреть в sessions/ на новые файлы


def start_account(account):
    STARTED_SESSIONS.add(account["session_name"])
    MONITOR.heartbeat(account["session_name"])
    spawn(account_sender(account), f"аккаунт {account['session_name']}")


def cleanup_send_logs():
    """Удаляет send_logs/*_<дата>.txt старше SEND_LOGS_KEEP_DAYS дней."""
    cutoff = datetime.now().date() - timedelta(days=SEND_LOGS_KEEP_DAYS)
    removed = 0
    for f in os.listdir(SEND_LOGS_DIR):
        m = re.search(r"_(\d{4}-\d{2}-\d{2})\.txt$", f)
        if not m:
            continue
        try:
            day = datetime.strptime(m.group(1), "%Y-%m-%d").date()
        except ValueError:
            continue
        if day < cutoff:
            try:
                os.remove(os.path.join(SEND_LOGS_DIR, f))
                removed += 1
            except OSError as e:
                logging.warning(f"⚠ Не удалось удалить старый send_logs/{f}: {e}")
    if removed:
        logging.info(f"🧹 Удалено старых файлов send_logs (старше {SEND_LOGS_KEEP_DAYS} дн.): {removed}")


async def session_watcher():
    """
    Раньше список аккаунтов собирался один раз при старте: новые .session,
    положенные в sessions/ во время работы, простаивали до перезапуска. Теперь
    раз в SESSION_RESCAN_INTERVAL новые файлы подхватываются на ходу. Заодно
    раз в сутки чистится send_logs/.
    """
    last_cleanup = None
    while True:
        try:
            today = datetime.now().date()
            if last_cleanup != today:
                cleanup_send_logs()
                last_cleanup = today

            names = discover_sessions(SESSIONS_DIR)
            known = STARTED_SESSIONS | {a["session_name"] for a in ACCOUNTS}
            new_names = [n for n in names if n not in known]
            if new_names:
                for acc in make_accounts(new_names, names):
                    ACCOUNTS.append(acc)
                    log(acc, "info", "🆕 Новая сессия в sessions/ — подключаем без перезапуска")
                    start_account(acc)
        except Exception as e:
            logging.error(f"❗ Проверка папки sessions/ не удалась: {e!r}")
        await asyncio.sleep(SESSION_RESCAN_INTERVAL)


# ------------------- Логика аккаунта -------------------
SESSION_LOCK_RETRY_DELAY = 30


async def account_sender(account):
    while (lock := try_acquire_session_lock(account)) is None:
        log(account, "info", f"Сессия занята — повтор через {SESSION_LOCK_RETRY_DELAY} сек")
        await asyncio.sleep(SESSION_LOCK_RETRY_DELAY)

    with lock:
        await run_account(account)


async def run_account(account):
    client = await connect_with_retries(account)
    if client is None:
        return

    daily_report = None
    remove_session = False
    try:
        try:
            authorized = await client.is_user_authorized()
        except (UnauthorizedError, AuthKeyError) as e:
            log(account, "error", f"☠ Ошибка авторизации: {e}")
            return
        except Exception as e:
            log(account, "error", f"❗ Ошибка авторизации: {e}")
            return

        if not authorized:
            log(account, "error", "☠ Сессия не авторизована (требуется вход по номеру телефона) — удаляем .session и освобождаем прокси")
            remove_session = True
            return

        name = account["session_name"]
        logging.info(f"✅ Аккаунт {name} авторизован")
        CONNECTED_CLIENTS[name] = client
        MONITOR.heartbeat(name)
        daily_report = spawn(send_daily_report(account, client), f"ежедневные проверки {name}")
        remove_session = await run_connected_account(account, client)
    finally:
        CONNECTED_CLIENTS.pop(account["session_name"], None)
        if daily_report is not None:
            daily_report.cancel()
            await asyncio.gather(daily_report, return_exceptions=True)
        try:
            await disconnect_session_client(client)
        except Exception as e:
            log(account, "warning", f"⚠ Не удалось отключить клиент: {e}")
        if remove_session:
            remove_dead_session(account)


async def run_connected_account(account, client):
    """Ведёт аккаунт до остановки. True запрашивает удаление после отключения."""
    replied_users = set()
    reply_locks = {}
    inbox = IncomingReports(client, account["session_name"], REPORT_TOPICS, get_report_chat, REPORT_LABEL)

    @client.on(events.NewMessage(incoming=True))
    async def auto_reply(event):
        try:
            if not event.is_private:
                if event.is_group and getattr(event.message.reply_to, "forum_topic", False):
                    if REPORT_CHAT_ID is None and REPORT_TOPICS.knows_chat(event.chat_id):
                        await asyncio.wait_for(get_report_chat(client), EVENING_SUMMARY_SEND_TIMEOUT)
                    if event.chat_id == REPORT_CHAT_ID:
                        await REPORT_TOPICS.reply(client, event, CONNECTED_CLIENTS)
                return

            await inbox.record(event.message)
            sender = await asyncio.wait_for(event.get_sender(), NETWORK_TIMEOUT_SECONDS)
            if sender is None or sender.bot or sender.id in (inbox.account_id, 777000):
                return

            # --- Обычный авто-ответ ---
            reply_text = load_autoreply_text(account)
            if reply_text and sender.id not in replied_users:
                # События одного диалога могут прийти одновременно. При ошибке
                # первого ответа следующее событие получает возможность повторить.
                async with reply_locks.setdefault(sender.id, asyncio.Lock()):
                    if sender.id in replied_users:
                        return
                    await asyncio.sleep(random.uniform(2.0, 6.0))
                    await asyncio.wait_for(client.send_message(event.chat_id, reply_text), NETWORK_TIMEOUT_SECONDS)
                    replied_users.add(sender.id)
                    log(account, "info", f"🤖 Авто-ответ пользователю {event.chat_id}")

        except asyncio.TimeoutError:
            log(account, "warning", "⏱ Таймаут в авто-ответчике — пропускаем это сообщение")
        except Exception as e:
            log(account, "error", f"Ошибка авто-ответчика: {e}")

    async with inbox:
        return await run_sending_cycles(account, client)


async def run_sending_cycles(account, client):
    # Для daiPoparit окно рассылки не ограничивает вступления в первый день.
    local_profile = CLIENT_NAME == "daiPoparit" and GROUPS_DIR == BASE_DIR
    use_folders = local_profile and os.path.isfile(FOLDER_INVITE_LINKS_FILE)
    try:
        if local_profile and (use_folders or not load_groups(FOLDER_INVITE_LINK_FILE)):
            first_day = get_account_first_day(account)
            if is_lurk_only_day(first_day) or os.path.exists(join_wait_file(account)):
                if use_folders:
                    await join_first_day_folders(client, account, first_day)
                else:
                    try:
                        await join_first_day_groups(client, account, first_day)
                    except asyncio.TimeoutError:
                        pass
            await wait_for_cycle(client, account)
        else:
            await wait_for_cycle(client, account)
            is_first_run = not os.path.exists(get_first_day_file(account))
            first_day = get_account_first_day(account)
            if is_first_run:
                try:
                    await run_with_timeout(
                        client, account, bulk_join_via_folder_link(client, account),
                        "массовое вступление по ссылке-папке",
                    )
                except asyncio.TimeoutError:
                    pass
    except (UnauthorizedError, AuthKeyError) as e:
        await stop_account(client, account, e)
        return

    last_assigned_groups = None

    first_cycle = True
    while True:
        if not first_cycle:
            try:
                await wait_for_cycle(client, account)
            except (UnauthorizedError, AuthKeyError) as e:
                await stop_account(client, account, e)
                return
        first_cycle = False

        if account["session_name"] in PENDING_REMOVAL:
            log(account, "error", "☠ Аккаунт помечен на удаление (0 сообщений за день) — удаляем .session и освобождаем прокси")
            return True

        # 📩 Пишем в SpamBot перед началом цикла
        if ENABLE_SPAMBOT_CHECK:
            try:
                await run_with_timeout(
                    client, account, client.send_message("SpamBot", "/start"),
                    "сообщение в SpamBot",
                )
                log(account, "info", "📨 Отправлен /start в SpamBot")

                # небольшая пауза как у человека
                await asyncio.sleep(random.uniform(3, 7))

            except (UnauthorizedError, AuthKeyError) as e:
                await stop_account(client, account, e)
                return

            except asyncio.TimeoutError:
                pass

            except Exception as e:
                log(account, "warning", f"⚠ Не удалось написать в SpamBot: {e}")

        stats = {"success": 0, "forbidden": 0, "flood": 0, "error": 0, "lurk": 0, "skipped": 0}
        start_time = datetime.now()
        try:
            all_groups = await run_with_timeout(
                client, account, get_joined_groups(client, account), "получение списка диалогов"
            )
        except (UnauthorizedError, AuthKeyError) as e:
            await stop_account(client, account, e)
            return
        except asyncio.TimeoutError:
            continue

        # Свежевступленные группы (обычно после bulk_join_via_folder_link)
        # ещё "отлёживаются" — не шлём в них, пока не пройдёт задержка.
        all_groups = filter_ready_groups(account, all_groups)

        order_day = datetime.now().date()
        valid_groups = get_account_groups(account, all_groups, order_day)
        if valid_groups != last_assigned_groups:
            log(account, "info", f"🎯 Доступно групп из списка на сегодня: {len(valid_groups)}")
            last_assigned_groups = valid_groups

        if not valid_groups:
            logging.error(f"{account['session_name']}: нет групп, ждём следующего цикла")
            continue

        for group in valid_groups:
            try:
                await _process_group(client, account, first_day, group, stats, order_day)
            except (UnauthorizedError, AuthKeyError) as e:
                await stop_account(client, account, e)
                return
            if datetime.now().date() != order_day:
                break

        # Отчёты в личку владельцу убраны (см. send_evening_summary) — итоги
        # цикла просто уходят в общий лог-файл, а не отдельным сообщением.
        log(
            account, "info",
            f"📊 Итоги цикла: начало {start_time.strftime('%H:%M:%S')}, "
            f"успешно {stats['success']}, нет прав {stats['forbidden']}, "
            f"FloodWait {stats['flood']}, ошибки {stats['error']}, "
            f"разведка {stats['lurk']}, пропущено {stats['skipped']}"
        )


# Открытые lock-файлы — держим ссылки до конца процесса, иначе файл закроется
# и блокировка снимется.
_INSTANCE_LOCKS = {}


def try_lock_file(path):
    """Возвращает открытый lock-файл или None, если его держит другой клиент."""
    fh = open(path, "a+b")
    try:
        if os.name == "nt":
            import msvcrt
            fh.seek(0)
            msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as e:
        fh.close()
        if e.errno not in (errno.EACCES, errno.EAGAIN):
            raise
        return None
    return fh


def try_acquire_session_lock(account):
    # Файл остаётся на месте после закрытия: все процессы блокируют один путь.
    return try_lock_file(os.path.realpath(get_session_path(account)) + ".lock")


def acquire_single_instance_lock(name):
    """Удерживает блокировку экземпляра скрипта до выхода из процесса."""
    fh = try_lock_file(os.path.join(BASE_DIR, f"{name}.lock"))
    if fh is None:
        return False
    _INSTANCE_LOCKS[name] = fh
    return True


ACCOUNTS = build_accounts()


def watch_launcher_exit():
    """Запрашивает завершение процесса после закрытия канала родителем."""
    loop = asyncio.get_running_loop()
    main_task = asyncio.current_task()
    launcher_exited = asyncio.Event()

    def request_shutdown():
        launcher_exited.set()
        main_task.cancel()

    def wait_for_pipe():
        try:
            os.read(0, 1)
        except OSError as e:
            logging.warning(f"Не удалось прочитать канал запускающего скрипта: {e}")
        try:
            loop.call_soon_threadsafe(request_shutdown)
        except RuntimeError:
            pass  # Цикл уже закрыт.

    # Чтение из канала блокируется до выхода родителя и не должно задерживать выход ребёнка.
    threading.Thread(target=wait_for_pipe, daemon=True).start()
    return launcher_exited


async def main():
    if not acquire_single_instance_lock("auto_senderNoPrem"):
        logging.error("auto_senderNoPrem.py уже запущен — второй экземпляр не стартуем")
        return
    if __name__ == "__main__":
        try:
            start_watchdog()
        except OSError as exc:
            logging.error("Не удалось запустить наблюдатель за остановкой (%s)", type(exc).__name__)
    spawn(MONITOR.run(CONNECTED_CLIENTS), "мониторинг аккаунтов и входящих")
    if not ACCOUNTS:
        logging.warning(f"В {SESSIONS_DIR} пока нет ни одного .session — ждём, новые файлы подхватятся сами")
    launcher_exited = None
    if os.environ.get("AUTOSENDER_WATCH_LAUNCHER") == "1":
        launcher_exited = watch_launcher_exit()
    for acc in list(ACCOUNTS):
        start_account(acc)
    try:
        await asyncio.gather(proxy_expiry_watcher(), evening_summary_watcher(), session_watcher())
    except asyncio.CancelledError:
        if launcher_exited is None or not launcher_exited.is_set():
            raise
        logging.info("Запускающий скрипт завершился — закрываем сессии")


if __name__ == "__main__":
    asyncio.run(main())
