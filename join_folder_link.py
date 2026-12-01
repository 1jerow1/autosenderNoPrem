"""
Вступает во ВСЕ чаты из ссылок-папок (t.me/addlist/...) на всех аккаунтах из
sessions/ одним вызовом на ссылку — вместо вступления в каждую группу по
отдельности (как это делает auto_senderNoPrem.py при обычной проверке групп).

Использование:
    python join_folder_link.py [ссылка_или_slug ...] [--session ИМЯ ...]
Без ссылок берёт ссылку из folder_invite_link.txt (создаётся
make_folder_link.py). Без --session — все аккаунты из sessions/.

Без премиума Telegram разрешает состоять только в 2 общих папках, поэтому
после вступления папка сразу удаляется (группы остаются) — так можно пройти
сколько угодно ссылок подряд. --keep-folder оставляет папку как есть.
"""
import argparse
import asyncio
import os

from telethon import utils
from telethon.errors import AuthKeyError, FloodWaitError, RPCError, UnauthorizedError
from telethon.tl.functions.chatlists import (
    CheckChatlistInviteRequest,
    JoinChatlistInviteRequest,
    LeaveChatlistRequest,
)
from telethon.tl.types import InputChatlistDialogFilter, PeerChannel, PeerChat, PeerUser
from telethon.tl.types.chatlists import ChatlistInviteAlready

import auto_senderNoPrem as sender


def extract_slug(link_or_slug):
    s = link_or_slug.strip()
    for prefix in ("https://t.me/addlist/", "http://t.me/addlist/", "t.me/addlist/"):
        if s.lower().startswith(prefix):
            return s[len(prefix):]
    return s.rsplit("/", 1)[-1]


def peers_to_input(peers, chats, users):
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


async def drop_folder(client, name, slug):
    """Удаляет саму папку этой ссылки, НЕ выходя из её групп (peers=[])."""
    result = await client(CheckChatlistInviteRequest(slug))
    if not isinstance(result, ChatlistInviteAlready):
        return
    await client(LeaveChatlistRequest(InputChatlistDialogFilter(result.filter_id), peers=[]))
    print(f"[{name}] папка удалена, группы остались")


async def join_link(client, name, slug, keep_folder):
    try:
        result = await client(CheckChatlistInviteRequest(slug))
        if isinstance(result, ChatlistInviteAlready):
            missing = result.missing_peers
            already = len(result.already_peers)
        else:
            missing = result.peers
            already = 0

        if not missing:
            print(f"[{name}] {slug}: уже состоит во всех чатах из ссылки (было: {already})")
        else:
            input_peers = peers_to_input(missing, result.chats, result.users)
            if not input_peers:
                print(f"[{name}] {slug}: нечего вступать (0 распознанных чатов из {len(missing)})")
                return

            await client(JoinChatlistInviteRequest(slug, peers=input_peers))
            print(f"[{name}] {slug}: вступил в {len(input_peers)} чатов (уже было: {already})")

        if not keep_folder:
            await drop_folder(client, name, slug)

    except FloodWaitError as e:
        print(f"[{name}] {slug}: FloodWait {e.seconds} сек — пропускаем в этот раз, повтори запуск позже")
    except RPCError as e:
        print(f"[{name}] {slug}: ошибка Telegram API: {e.__class__.__name__}: {e}")


async def join_with_account(account, slugs, link_delay, keep_folder):
    lock = sender.try_acquire_session_lock(account)
    if lock is None:
        print(f"[{account['session_name']}] Сессия занята — пропускаю аккаунт")
        return

    with lock:
        await join_account_folders(account, slugs, link_delay, keep_folder)


async def join_account_folders(account, slugs, link_delay, keep_folder):
    name = account["session_name"]
    try:
        client = await sender.connect_client(account)
    except (UnauthorizedError, AuthKeyError) as e:
        print(f"[{name}] мёртвый/забаненный аккаунт: {e}")
        return
    except Exception as e:
        print(f"[{name}] не удалось подключиться: {e}")
        return

    try:
        for i, slug in enumerate(slugs):
            await join_link(client, name, slug, keep_folder)
            if i < len(slugs) - 1:
                await asyncio.sleep(link_delay)
    finally:
        await sender.disconnect_session_client(client)


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("links", nargs="*")
    parser.add_argument("--session", action="append", default=None,
                        help="только этот аккаунт (имя .session без расширения), можно несколько раз")
    parser.add_argument("--delay", type=float, default=3.0, help="пауза между аккаунтами, сек")
    parser.add_argument("--link-delay", type=float, default=30.0, help="пауза между ссылками на одном аккаунте, сек")
    parser.add_argument("--keep-folder", action="store_true", help="не удалять папку после вступления")
    args = parser.parse_args()

    if not sender.acquire_single_instance_lock("join_folder_link"):
        print("join_folder_link.py уже запущен — второй экземпляр не стартуем")
        return

    if args.links:
        links = args.links
    else:
        link_path = sender.FOLDER_INVITE_LINK_FILE
        if not os.path.exists(link_path):
            print(
                f"Ссылка не передана и файл {link_path} не найден. "
                f"Сначала запусти make_folder_link.py или передай ссылку аргументом."
            )
            return
        links = [open(link_path, "r", encoding="utf-8").read().strip()]

    slugs = [extract_slug(link) for link in links]

    accounts = sender.ACCOUNTS
    if args.session:
        accounts = [a for a in accounts if a["session_name"] in args.session]
    if not accounts:
        print(f"Нет подходящих аккаунтов в {sender.SESSIONS_DIR} — нечего запускать")
        return

    print(f"Аккаунтов: {len(accounts)}, ссылок: {len(slugs)}\n")

    for i, account in enumerate(accounts):
        await join_with_account(account, slugs, args.link_delay, args.keep_folder)
        if i < len(accounts) - 1:
            await asyncio.sleep(args.delay)


if __name__ == "__main__":
    asyncio.run(main())
