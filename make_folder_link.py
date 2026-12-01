"""
Создаёт папку с чатами из groups.txt на одном аккаунте и экспортирует
ссылку-приглашение (t.me/addlist/...), по которой ЛЮБОЙ другой аккаунт может
вступить сразу во все чаты одним вызовом (см. join_folder_link.py) вместо
вступления в каждую группу по отдельности.

Ограничение Telegram: в ссылку попадают только публичные группы/каналы, либо
приватные — если у ЭТОГО аккаунта есть права администратора приглашать в них.
Обычным участником приватную группу в ссылку не включить, такие группы будут
пропущены с предупреждением. Лимит — 100 чатов на одну ссылку (200 у Premium).

Использование:
    python make_folder_link.py [session_name] ["Название папки"]
Без аргументов берёт session_name из FOLDER_SESSION_NAME ниже.
"""
import argparse
import asyncio
import os
import random

from telethon import utils
from telethon.errors import RPCError
from telethon.tl.functions.chatlists import ExportChatlistInviteRequest, GetExportedInvitesRequest
from telethon.tl.functions.messages import GetDialogFiltersRequest, UpdateDialogFilterRequest
from telethon.tl.types import DialogFilter, DialogFilterChatlist, InputChatlistDialogFilter, TextWithEntities

import auto_senderNoPrem as sender

FOLDER_SESSION_NAME = "100"
FOLDER_TITLE = "Рассылка"
MAX_CHATS_PER_LINK = 100


def pick_free_filter_id(existing_filters):
    """Папки (dialog filters) 0 и 1 зарезервированы под системные, свои
    начинаются с 2 — берём первый свободный номер."""
    used_ids = {getattr(f, "id", None) for f in existing_filters}
    candidate = 2
    while candidate in used_ids:
        candidate += 1
    return candidate


def find_filter_by_title(existing_filters, title):
    """Если папка с таким названием уже есть — переиспользуем её (id и тип),
    чтобы повторные запуски не плодили дубликаты вместо одной и той же папки."""
    for f in existing_filters:
        existing_title = getattr(f, "title", None)
        text = getattr(existing_title, "text", None)
        if text == title:
            return f
    return None


def build_account(session_name):
    account = {
        "session_name": session_name,
        "api_id": sender.DEFAULT_API_ID,
        "api_hash": sender.DEFAULT_API_HASH,
        "auto_reply": "",
        "proxy": None,
    }
    # используем ту же привязку прокси, что и у самой рассылки, если она есть
    with sender.proxy_bindings_lock():
        bindings = sender.load_proxy_bindings(sender.PROXY_BINDINGS_FILE)
    proxy_line = bindings.get(sender.proxy_binding_key(session_name))
    if proxy_line:
        account["proxy"] = sender.parse_proxy_line(proxy_line)
    return account


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("session_name", nargs="?", default=FOLDER_SESSION_NAME)
    parser.add_argument("title", nargs="?", default=FOLDER_TITLE)
    args = parser.parse_args()

    account = build_account(args.session_name)
    lock = sender.try_acquire_session_lock(account)
    if lock is None:
        print(f"[{args.session_name}] Сессия занята — создание ссылки пропущено")
        return

    with lock:
        await make_folder_link(account, args.title)


async def make_folder_link(account, title):
    try:
        client = await sender.connect_client(account)
    except Exception as e:
        print(f"Не удалось подключиться к {account['session_name']}: {e}")
        return

    try:
        groups = sender.load_groups(sender.GROUPS_FILE)
        print(f"Групп в {sender.GROUPS_FILE}: {len(groups)}")

        input_peers = []
        resolved_groups = []  # исходные строки groups.txt, синхронно с input_peers
        skipped = []
        private_skipped = []
        for group in groups:
            try:
                entity = await client.get_entity(group)
            except Exception as e:
                # Один транзитный сбой (прокси/сеть моргнули) не должен сразу
                # списывать рабочую группу в мёртвые — пробуем ещё раз.
                await asyncio.sleep(3.0)
                try:
                    entity = await client.get_entity(group)
                except Exception as e2:
                    skipped.append((group, e2))
                    continue
            # Telegram жёстко лимитирует резкие пачки ResolveUsernameRequest —
            # без паузы между группами он быстро начинает отвечать ошибками
            # на все запросы подряд в этом соединении.
            await asyncio.sleep(random.uniform(2.0, 4.0))
            # В шаринг-ссылку попадают только публичные группы/каналы (с
            # @username) либо приватные, где у ЭТОГО аккаунта есть права
            # администратора приглашать — обычным участником такую группу
            # в ссылку не включить, Telegram рубит экспорт целиком.
            if not getattr(entity, "username", None):
                private_skipped.append(group)
                continue
            input_peers.append(utils.get_input_peer(entity))
            resolved_groups.append(group)

        if skipped:
            print(f"\nПропущено {len(skipped)} групп (не резолвятся, мёртвый юзернейм и т.п.):")
            for group, e in skipped:
                print(f"  - {group}: {e}")

        if private_skipped:
            print(f"\nПропущено {len(private_skipped)} приватных групп (нет прав админа на приглашения, в ссылку не включить):")
            for group in private_skipped:
                print(f"  - {group}")

        if not input_peers:
            print("\nНет ни одной подходящей группы — экспортировать нечего")
            return

        if len(input_peers) > MAX_CHATS_PER_LINK:
            print(f"\n⚠ {len(input_peers)} групп больше лимита {MAX_CHATS_PER_LINK} на ссылку — беру первые {MAX_CHATS_PER_LINK}")
            input_peers = input_peers[:MAX_CHATS_PER_LINK]
            resolved_groups = resolved_groups[:MAX_CHATS_PER_LINK]

        joined_groups_path = sender.FOLDER_GROUPS_FILE
        with open(joined_groups_path, "w", encoding="utf-8") as f:
            f.write("\n".join(resolved_groups) + "\n")
        print(f"\nСписок реально доступных групп ({len(resolved_groups)}) сохранён в {joined_groups_path}")

        existing = await client(GetDialogFiltersRequest())
        existing_filter = find_filter_by_title(existing.filters, title)
        reused = existing_filter is not None
        filter_id = existing_filter.id if reused else pick_free_filter_id(existing.filters)

        # После первого успешного экспорта ссылки Telegram сам превращает
        # папку из обычного DialogFilter в DialogFilterChatlist (с флагом
        # has_my_invites) — если при обновлении прислать сюда обычный
        # DialogFilter, папка "разжалуется" обратно и её экспортированные
        # ссылки перестают быть валидными (FilterIdInvalidError). Поэтому
        # сохраняем тот же тип, что уже был у папки.
        if isinstance(existing_filter, DialogFilterChatlist):
            new_filter = DialogFilterChatlist(
                id=filter_id,
                title=TextWithEntities(text=title, entities=[]),
                pinned_peers=[],
                include_peers=input_peers,
                has_my_invites=True,
            )
        else:
            new_filter = DialogFilter(
                id=filter_id,
                title=TextWithEntities(text=title, entities=[]),
                pinned_peers=[],
                include_peers=input_peers,
                exclude_peers=[],
            )
        await client(UpdateDialogFilterRequest(id=filter_id, filter=new_filter))
        action = "обновлена" if reused else "создана"
        print(f"\nПапка '{title}' {action} (id={filter_id}), чатов: {len(input_peers)}")

        # Если для этой папки уже есть экспортированная ссылка (например, с
        # прошлого запуска) — переиспользуем её вместо создания новой: у
        # обычных (не Premium) аккаунтов лимит ссылок на папку маленький.
        chatlist = InputChatlistDialogFilter(filter_id=filter_id)
        link_url = None
        try:
            existing_invites = await client(GetExportedInvitesRequest(chatlist=chatlist))
            if existing_invites.invites:
                link_url = existing_invites.invites[0].url
                print("\nИспользую уже существующую ссылку этой папки")
        except RPCError as e:
            # Папка ещё не зарегистрирована Telegram как chatlist (или
            # разжаловалась из-за обновления не тем типом фильтра в прошлый
            # раз) — ExportChatlistInviteRequest ниже сам создаст ссылку и
            # заодно переведёт папку обратно в рабочее состояние.
            print(f"\n(Не удалось получить существующие ссылки папки: {e.__class__.__name__}: {e} — создаю новую)")

        if link_url is None:
            invite = await client(ExportChatlistInviteRequest(
                chatlist=chatlist,
                title=title,
                peers=input_peers,
            ))
            link_url = invite.invite.url

        link_path = sender.FOLDER_INVITE_LINK_FILE
        with open(link_path, "w", encoding="utf-8") as f:
            f.write(link_url + "\n")

        print(f"\nСсылка готова: {link_url}")
        print(f"Сохранена в {link_path}")
        print("Дальше: python join_folder_link.py — вступит по ней всеми аккаунтами из sessions/")

    except RPCError as e:
        print(f"\nОшибка Telegram API: {e.__class__.__name__}: {e}")
    finally:
        await sender.disconnect_session_client(client)


if __name__ == "__main__":
    asyncio.run(main())
