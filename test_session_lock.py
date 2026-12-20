import os
import shutil
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path


class SessionLockTests(unittest.TestCase):
    def setUp(self):
        temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(temp_dir.cleanup)
        self.root = Path(temp_dir.name)
        for name in ("auto_senderNoPrem.py", "join_folder_link.py", "make_folder_link.py", "report_topics.py",
                     "launch_all_clients.py", "incoming_reports.py", "monitoring.py", "sender_watchdog.py"):
            shutil.copyfile(Path(__file__).with_name(name), self.root / name)
        (self.root / "local_defaults.json").write_text(
            '{"owner_id": 111, "report_chat_link": "https://t.me/+test-root-chat"}',
            encoding="utf-8",
        )
        (self.root / "sessions").mkdir()
        (self.root / "sessions" / "test.session").touch()

    def run_case(self, source, *args, client="", timeout=20):
        result = subprocess.run(
            [sys.executable, "-B", "-c", textwrap.dedent(source), *args],
            cwd=self.root,
            capture_output=True,
            text=True,
            encoding="utf-8",
            env={**os.environ, "PYTHONIOENCODING": "utf-8", "AUTOSENDER_CLIENT": client},
            timeout=timeout,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_hourly_slots_survive_night_restart_and_overrun(self):
        self.run_case("""
            from datetime import datetime, timedelta
            import auto_senderNoPrem as sender

            accounts = [{"session_name": n} for n in ("b", "c", "100", "a")]
            sender.ACCOUNTS = accounts
            opening = datetime(2026, 12, 2, 9)
            for hour in range(15):
                start = opening + timedelta(hours=hour)
                now = start - timedelta(seconds=1)
                slots = [sender.next_cycle_start(a, now) for a in accounts]
                assert slots == [start + timedelta(minutes=m) for m in (30, 45, 0, 15)]
            for now in (opening - timedelta(hours=9), opening - timedelta(minutes=1)):
                assert sender.next_cycle_start(accounts[1], now) == opening + timedelta(minutes=45)
            assert sender.next_cycle_start(accounts[0], opening + timedelta(minutes=96)) == opening + timedelta(minutes=150)
            sender.PENDING_REMOVAL.add("a")
            assert sender.next_cycle_start(accounts[1], opening) == opening + timedelta(minutes=40)
        """)

    def test_profiles_release_locks_when_launcher_is_terminated(self):
        profile = self.prepare_second_client()
        for directory in (self.root, profile):
            (directory / "sessions" / "test.session").unlink()
        worker = self.root / "auto_senderNoPrem.py"
        worker.rename(self.root / "worker_impl.py")
        worker.write_text(textwrap.dedent("""
            import os
            import asyncio
            import worker_impl
            from pathlib import Path

            name = os.environ["AUTOSENDER_CLIENT"] or "main"
            Path(f"{name}.test.pid").write_text(str(os.getpid()))

            async def idle_watcher():
                Path(f"{name}.ready").touch()
                await asyncio.Event().wait()

            worker_impl.session_watcher = idle_watcher
            asyncio.run(worker_impl.main())
        """), encoding="utf-8")

        self.run_case("""
            import os
            import signal
            import subprocess
            import sys
            import time
            from pathlib import Path

            os.environ["PROXYLINE_API_KEY"] = ""
            from worker_impl import try_lock_file

            locks = {
                "main": Path("auto_senderNoPrem.lock"),
                "client2": Path("clients/client2/auto_senderNoPrem.lock"),
            }

            def busy(path):
                if not path.exists():
                    return False
                handle = try_lock_file(path)
                if handle is None:
                    return True
                handle.close()
                return False

            def wait_until(predicate):
                deadline = time.monotonic() + 15
                while time.monotonic() < deadline:
                    if predicate():
                        return True
                    time.sleep(0.03)
                return False

            for attempt in range(2):
                for profile in locks:
                    Path(f"{profile}.ready").unlink(missing_ok=True)
                launch = subprocess.Popen(
                    [sys.executable, "-B", "launch_all_clients.py"],
                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                )
                try:
                    assert wait_until(lambda: all(Path(f"{p}.ready").exists() for p in locks)), attempt
                    assert all(busy(path) for path in locks.values())
                    launch.terminate()
                    launch.wait(timeout=5)
                    assert wait_until(lambda: not any(busy(path) for path in locks.values())), (
                        "A worker still holds its profile lock after the launcher exited"
                    )
                finally:
                    if launch.poll() is None:
                        launch.terminate()
                        launch.wait(timeout=5)
                    for profile, path in locks.items():
                        pid_file = Path(f"{profile}.test.pid")
                        if busy(path) and pid_file.is_file():
                            try:
                                os.kill(int(pid_file.read_text()), signal.SIGTERM)
                            except ProcessLookupError:
                                pass
                    wait_until(lambda: not any(busy(path) for path in locks.values()))
        """, timeout=100)

    def test_proxy_alerts_use_only_the_owner_bot_in_additional_profiles(self):
        self.prepare_second_client()
        self.run_case("""
            import asyncio
            import io
            import json
            from pathlib import Path
            from unittest.mock import AsyncMock, Mock, patch
            import auto_senderNoPrem as sender

            async def check():
                client = Mock(is_connected=Mock(return_value=True), send_message=AsyncMock())
                with patch.dict(sender.os.environ, {"AUTOSENDER_PROXY_BOT_TOKEN": "123:test"}), \\
                        patch.object(sender.urllib.request, "urlopen") as bot_api, \\
                        patch.object(sender, "send_to_report_chat", new_callable=AsyncMock) as report, \\
                        patch.dict(sender.CONNECTED_CLIENTS, {"test": client}):
                    bot_api.side_effect = lambda *a, **k: io.StringIO('{"ok": true}')
                    assert await sender.send_proxy_alert("Прокси закончился")
                    request = bot_api.call_args.args[0]
                    assert request.full_url == "https://api.telegram.org/bot123:test/sendMessage"
                    assert request.get_method() == "POST"
                    assert json.loads(request.data) == {
                        "chat_id": sender.MAIN_OWNER_ID, "text": "Прокси закончился",
                    }
                    assert sender.MAIN_OWNER_ID != sender.OWNER_ID

                    bot_api.side_effect = lambda *a, **k: io.StringIO('{"ok": false}')
                    assert not await sender.send_proxy_alert("rejected")
                    bot_api.side_effect = TimeoutError
                    assert not await sender.send_proxy_alert("timeout")
                    sender.os.environ.pop("AUTOSENDER_PROXY_BOT_TOKEN")
                    bot_api.reset_mock()
                    assert not await sender.send_proxy_alert("missing token")
                    bot_api.assert_not_called()
                    Path("proxy_bot_token.txt").write_text("123:local", encoding="utf-8-sig")
                    bot_api.side_effect = lambda *a, **k: io.StringIO('{"ok": true}')
                    assert await sender.send_proxy_alert("local token")
                    assert "/bot123:local/" in bot_api.call_args.args[0].full_url
                    report.assert_not_awaited()
                    client.send_message.assert_not_awaited()

            asyncio.run(check())
        """, client="client2")

    def prepare_second_client(self):
        profile = self.root / "clients" / "client2"
        for directory in (profile / "sessions", profile / "messages", profile / "autoreply",
                          self.root / "messages", self.root / "autoreply"):
            directory.mkdir(parents=True, exist_ok=True)
        (profile / "sessions" / "test.session").touch()
        (profile / "settings.json").write_text(
            '{"owner_id": 222, "report_chat_link": "https://t.me/+second-client"}', encoding="utf-8",
        )
        for directory, text in ((self.root, "first"), (profile, "second")):
            (directory / "messages" / "default.txt").write_text(text, encoding="utf-8")
            (directory / "autoreply" / "default.txt").write_text(f"{text} reply", encoding="utf-8")
        return profile

    def test_local_groups_never_use_shared_invite_or_targets(self):
        profile = self.prepare_second_client()
        (profile / "groups.txt").touch()
        self.run_case("""
            from pathlib import Path
            import auto_senderNoPrem as sender

            profile = Path.cwd() / 'clients' / 'client2'
            assert Path(sender.GROUPS_FILE) == profile / 'groups.txt'
            assert Path(sender.FOLDER_GROUPS_FILE) == profile / 'groups_joined.txt'
            assert Path(sender.FOLDER_INVITE_LINK_FILE) == profile / 'folder_invite_link.txt'
            assert sender.load_groups(sender.FOLDER_GROUPS_FILE) == []
        """, client="client2")

    def test_clients_keep_messages_accounts_and_reports_separate_with_shared_groups(self):
        profile = self.prepare_second_client()
        (profile / "sessions" / "another.session").touch()
        self.run_case("""
            from pathlib import Path
            import auto_senderNoPrem as sender

            root = Path.cwd()
            assert Path(sender.BASE_DIR) == root / 'clients' / 'client2'
            assert [a['session_name'] for a in sender.ACCOUNTS] == ['another', 'test']
            account = sender.ACCOUNTS[1]
            assert sender.load_message_text(account) == 'second'
            assert sender.load_autoreply_text(account) == 'second reply'
            assert sender.OWNER_ID == 222
            assert sender.REPORT_CHAT_LINK == 'https://t.me/+second-client'
            assert Path(sender.REPORT_TOPICS.path).parent == Path(sender.BASE_DIR)
            assert Path(sender.SEND_LOGS_DIR).parent == Path(sender.BASE_DIR)
            assert Path(sender.GROUPS_FILE) == root / 'groups.txt'
            assert Path(sender.FOLDER_GROUPS_FILE) == root / 'groups_joined.txt'
            assert Path(sender.FOLDER_INVITE_LINK_FILE) == root / 'folder_invite_link.txt'
            assert Path(sender.PROXIES_FILE) == root / 'proxies.txt'
        """, client="client2")
        self.run_case("""
            from pathlib import Path
            import auto_senderNoPrem as sender

            assert Path(sender.BASE_DIR) == Path.cwd()
            assert [a['session_name'] for a in sender.ACCOUNTS] == ['test']
            assert sender.load_message_text(sender.ACCOUNTS[0]) == 'first'
            assert sender.load_autoreply_text(sender.ACCOUNTS[0]) == 'first reply'
        """)

    def test_main_preserves_bold_post_and_emoji_offsets(self):
        (self.root / "messages").mkdir()
        (self.root / "messages/default.txt").write_text("📦 **Заголовок**\n• **Текст**", encoding="utf-8")
        self.run_case("""
            import asyncio
            from datetime import date
            from unittest.mock import AsyncMock, MagicMock
            from telethon.tl.types import MessageEntityBold
            import auto_senderNoPrem as sender

            client = MagicMock()
            client.send_message = AsyncMock()
            sender.simulate_human_presence = AsyncMock()
            sender.asyncio.sleep = AsyncMock()
            asyncio.run(sender._send_forward(client, 'group', sender.ACCOUNTS[0], date.today()))
            client.send_message.assert_awaited_once_with(
                'group', '📦 Заголовок\\n• Текст',
                formatting_entities=[MessageEntityBold(3, 9), MessageEntityBold(15, 5)],
            )
        """)

    def test_shared_proxy_limit_counts_both_clients_and_preserves_legacy_binding(self):
        profile = self.prepare_second_client()
        for directory in (self.root / "sessions", profile / "sessions"):
            (directory / "legacy.session").touch()
        for name in ("new1", "new2"):
            (profile / "sessions" / f"{name}.session").touch()

        legacy_proxy = "127.0.0.1:1080"
        available_proxy = "127.0.0.1:1081"
        (self.root / "proxies.txt").write_text(f"{legacy_proxy}\n{available_proxy}\n", encoding="utf-8")
        (self.root / "proxy_bindings.json").write_text(
            '{"test": "127.0.0.1:1080", "legacy": "127.0.0.1:1080", "client2/legacy": "127.0.0.1:1080"}',
            encoding="utf-8",
        )
        self.run_case("""
            import auto_senderNoPrem as sender
            from pathlib import Path
            from make_folder_link import build_account

            bindings = sender.load_proxy_bindings(sender.PROXY_BINDINGS_FILE)
            legacy = dict.fromkeys(("test", "legacy", "client2/legacy"), "127.0.0.1:1080")
            new = dict.fromkeys(("client2/new1", "client2/new2"), "127.0.0.1:1081")
            assert bindings == legacy | new, bindings
            assert build_account("new1")["proxy"]["port"] == 1081
            assert build_account("test")["proxy"] is None
            sender.release_proxy_binding("test")
            assert sender.load_proxy_bindings(sender.PROXY_BINDINGS_FILE)["test"] == "127.0.0.1:1080"
            assert sender.get_used_proxies() == {
                "127.0.0.1:1080": ["legacy"],
                "127.0.0.1:1081": ["new1", "new2"],
            }

            Path("sessions/legacy.session").unlink()
            del legacy["legacy"]
            assert sender.assign_shared_proxies(["legacy", "new1", "new2", "test"]) == legacy | new
        """, client="client2")

    def test_profiles_can_share_report_invite(self):
        profile = self.prepare_second_client()
        shutil.copyfile(self.root / "local_defaults.json", profile / "settings.json")
        for name in ("", "client2"):
            self.run_case("""
                import asyncio
                from unittest.mock import AsyncMock, Mock
                from telethon.tl.types import PeerChannel
                import auto_senderNoPrem as sender

                client = AsyncMock()
                client.is_connected = Mock(return_value=True)
                chat = PeerChannel(122)
                client.get_entity.return_value = chat
                sender.CONNECTED_CLIENTS = {"test": client}
                assert asyncio.run(sender.send_to_report_chat("test"))
                client.get_entity.assert_awaited_once_with(sender.REPORT_CHAT_LINK)
                client.send_message.assert_awaited_once_with(chat, f"[{sender.CLIENT_NAME or 'main'}] test")
            """, client=name)

    def test_distinct_report_invites_for_same_telegram_chat_are_rejected(self):
        self.prepare_second_client()
        self.run_case("""
            import asyncio
            from unittest.mock import AsyncMock
            from telethon.tl.types import PeerChannel
            import auto_senderNoPrem as sender

            async def check():
                chat = PeerChannel(122)
                client = AsyncMock()
                client.get_entity.return_value = chat
                try:
                    await sender.get_report_chat(client)
                except ValueError:
                    pass
                else:
                    raise AssertionError('Clients share one Telegram report chat')
                client.get_entity.side_effect = [chat, PeerChannel(133)]
                assert await sender.get_report_chat(client) is chat

            asyncio.run(check())
        """, client="client2")

    def test_profile_without_owner_routes_group_messages_only_from_its_report_chat(self):
        profile = self.prepare_second_client()
        (profile / "settings.json").write_text(
            '{"report_chat_link": "https://t.me/+second-client"}', encoding="utf-8",
        )
        self.run_case("""
            import asyncio
            from types import SimpleNamespace
            from unittest.mock import AsyncMock
            import auto_senderNoPrem as sender

            async def run():
                assert sender.OWNER_ID is None
                report_chat_id = -1000000000122
                account = sender.ACCOUNTS[0]
                received = []

                def register_handler(builder):
                    def register(handler):
                        received.append(handler)
                        return handler
                    return register

                async def verify_chat(client):
                    sender.REPORT_CHAT_ID = report_chat_id

                client = SimpleNamespace(on=register_handler)
                sender.get_report_chat = AsyncMock(side_effect=verify_chat)
                sender.REPORT_TOPICS = SimpleNamespace(
                    knows_chat=lambda chat_id: chat_id == report_chat_id, reply=AsyncMock(),
                )
                message = SimpleNamespace(reply_to=SimpleNamespace(forum_topic=True))
                chat_event = SimpleNamespace(
                    is_private=False, is_group=True, sender_id=999, chat_id=report_chat_id,
                    message=message,
                )
                other_event = SimpleNamespace(**{**vars(chat_event), 'chat_id': report_chat_id - 1})

                async def during_startup(*args):
                    await received[0](other_event)
                    assert sender.get_report_chat.await_count == 0
                    await received[0](chat_event)
                    assert sender.get_report_chat.await_count == 1
                    sender.REPORT_TOPICS.reply.assert_awaited_once_with(client, chat_event, sender.CONNECTED_CLIENTS)

                sender.rest_with_keepalive = during_startup
                sender.bulk_join_via_folder_link = AsyncMock()
                sender.PENDING_REMOVAL.add(account['session_name'])
                assert await sender.run_connected_account(account, client)

            asyncio.run(run())
        """, client="client2")

    def test_client_colors_match_between_launcher_and_worker_and_stay_out_of_files(self):
        self.prepare_second_client()
        self.run_case("""
            import io
            import logging
            import os
            import re
            from contextlib import redirect_stderr, redirect_stdout
            from pathlib import Path
            from unittest.mock import Mock, patch

            import launch_all_clients as launcher

            startup = io.StringIO()
            worker = io.StringIO()
            fake_process = Mock()
            fake_process.wait.return_value = 0
            with patch.object(launcher, "supports_color", return_value=True, create=True):
                with redirect_stdout(startup), patch.object(launcher.subprocess, "Popen", return_value=fake_process):
                    assert launcher.main() == 0
                with redirect_stderr(worker), patch.dict(os.environ, {"AUTOSENDER_CLIENT": "client2"}):
                    import auto_senderNoPrem
                    logging.info("test-only output")

            sequence = chr(27)
            pattern = re.escape(sequence) + r"\\[(\\d+)m\\[([^]]+)\\]" + re.escape(sequence) + r"\\[0m"
            colors = {label: color for color, label in re.findall(pattern, startup.getvalue())}
            assert colors.keys() == {"main", "client2"}, startup.getvalue()
            assert colors["main"] != colors["client2"]
            assert f"{sequence}[{colors['client2']}m[client2]{sequence}[0m" in worker.getvalue()

            log = Path("clients/client2/log_forwarder.txt").read_text(encoding="utf-8")
            assert "test-only output" in log and sequence not in log and "[client2]" not in log
            assert launcher.format_client_label(Path.cwd(), "client2", io.StringIO()) == "[client2]"
        """)

    def test_daily_group_order_keeps_positions_and_is_saved_per_account(self):
        self.run_case("""
            import json
            from datetime import datetime
            from pathlib import Path
            from unittest.mock import patch

            import auto_senderNoPrem as sender

            class Clock(datetime):
                current = datetime(2026, 12, 1, 9)

                @classmethod
                def now(cls):
                    return cls.current

            sender.datetime = Clock
            account = {"session_name": "test"}
            other = {"session_name": "other"}
            groups = ["alpha", "beta", "charlie", "delta", "echo"]

            with patch.object(sender.random, "sample", side_effect=[
                ["delta", "beta", "alpha"], ["alpha", "echo", "charlie"]
            ]):
                assert sender.get_account_groups(account, groups) == ["delta", "beta", "alpha"]
                assert sender.get_account_groups(other, groups) == ["alpha", "echo", "charlie"]

            with patch.object(sender.random, "sample", side_effect=AssertionError("Reshuffled today")):
                assert sender.get_account_groups(account, groups[::-1]) == ["delta", "beta", "alpha"]
                assert sender.get_account_groups(account, ["alpha", "new", "delta"]) == ["delta", "alpha"]
                assert sender.get_account_groups(account, []) == []

            saved = json.loads(Path("accounts/test/assigned_groups.json").read_text(encoding="utf-8"))
            assert saved["groups"] == ["delta", "beta", "alpha"]

            Clock.current = datetime(2026, 12, 2, 9)
            with patch.object(sender.random, "sample", return_value=["new", "echo"]):
                assert sender.get_account_groups(account, ["echo", "delta", "new"]) == ["new", "echo"]
        """)

    def test_sender_honors_saved_order_and_reloads_after_midnight(self):
        for scenario in ("same-day", "overnight"):
            with self.subTest(scenario=scenario):
                self.run_case("""
                    import asyncio
                    import hashlib
                    import json
                    import sys
                    from datetime import datetime
                    from pathlib import Path
                    from unittest.mock import AsyncMock, patch

                    import auto_senderNoPrem as sender

                    overnight = sys.argv[1] == "overnight"
                    groups = ["charlie", "bravo", "alpha"]
                    account = sender.ACCOUNTS[0]
                    order_path = Path(sender.get_assigned_groups_file(account))
                    order_path.write_text(json.dumps({
                        "date": "2026-12-01",
                        "groups_hash": hashlib.sha256(b"alpha,bravo,charlie").hexdigest(),
                        "groups": ["charlie", "alpha"],
                    }), encoding="utf-8")

                    class Clock(datetime):
                        current = datetime(2026, 12, 1, 23, 59, 30) if overnight else datetime(2026, 12, 1, 9)

                        @classmethod
                        def now(cls):
                            return cls.current

                    class Client:
                        def on(self, event):
                            return lambda callback: callback

                    class AttemptedSend(Exception):
                        pass

                    async def rest(client, account, seconds):
                        if overnight:
                            Clock.current = datetime(2026, 12, 2, 9)

                    async def run():
                        sender.datetime = Clock
                        sender.ENABLE_SPAMBOT_CHECK = False
                        sender.FIRST_DAY_VIEW_ONLY = False
                        sender.SKIP_GROUP_CHANCE = 0
                        sender.rest_with_keepalive = rest
                        sender.bulk_join_via_folder_link = AsyncMock()
                        sender.ensure_connected = AsyncMock()
                        sender.enforce_send_cap = AsyncMock()
                        sender.get_joined_groups = AsyncMock(return_value=groups)
                        sender.filter_ready_groups = lambda account, groups: groups
                        sender.safe_send = AsyncMock(side_effect=AttemptedSend)
                        with patch.object(sender.random, "sample", return_value=["bravo", "alpha"]), \\
                             patch.object(sender.random, "shuffle", side_effect=list.reverse):
                            try:
                                await sender.run_connected_account(account, Client())
                            except AttemptedSend:
                                pass
                        first_group = "bravo" if overnight else "charlie"
                        sender.safe_send.assert_awaited_once()
                        assert sender.safe_send.await_args.args[-1] == first_group, sender.safe_send.await_args

                    asyncio.run(run())
                """, scenario)

    def test_all_entrypoints_respect_a_busy_session(self):
        self.run_case("""
            import asyncio
            import subprocess
            import sys
            from pathlib import Path
            from unittest.mock import AsyncMock

            import auto_senderNoPrem as sender
            import join_folder_link as join
            import make_folder_link as make

            holder = subprocess.Popen(
                [sys.executable, "-B", "-c",
                 "import sys; import auto_senderNoPrem as sender; "
                 "assert sender.acquire_single_instance_lock('sessions/test.session'); "
                 "print('locked', flush=True); sys.stdin.readline()"],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
            )

            async def check():
                started = asyncio.Event()

                async def unavailable(account):
                    assert sender.try_acquire_session_lock(account) is None
                    started.set()
                    raise sender.NoProxyError("offline")

                sender.SESSION_LOCK_RETRY_DELAY = 0
                connect = AsyncMock(side_effect=unavailable)
                sender.connect_client = connect
                account = sender.ACCOUNTS[0]
                sys.argv = ["make_folder_link.py", "test"]
                await make.main()
                await join.join_with_account(account, [], 0, False)
                worker = asyncio.create_task(sender.account_sender(account))
                try:
                    await asyncio.sleep(0)
                    assert connect.await_count == 0, connect.await_count
                    assert not worker.done()
                    other = {"session_name": "other"}
                    with sender.try_acquire_session_lock(other) as lock:
                        assert not lock.closed
                    holder.communicate(chr(10), timeout=5)
                    await asyncio.wait_for(started.wait(), timeout=2)
                    assert connect.await_count == 1
                finally:
                    worker.cancel()
                    await asyncio.gather(worker, return_exceptions=True)

            try:
                assert holder.stdout.readline().strip() == "locked"
                asyncio.run(check())
            finally:
                if holder.poll() is None:
                    holder.communicate(chr(10), timeout=5)
            assert holder.returncode == 0
            with sender.try_acquire_session_lock({"session_name": "test"}):
                assert Path("sessions/test.session.lock").is_file()
        """)

    def prepare_daipoparit_folders(self):
        profile = self.prepare_second_client().rename(self.root / "clients" / "daiPoparit")
        (self.root / "proxies.txt").write_text("127.0.0.1:1080", encoding="utf-8")
        (self.root / "folder_invite_link.txt").write_text("https://t.me/addlist/shared")
        (profile / "folder_invite_links.txt").write_text(
            "https://t.me/addlist/first\nhttps://t.me/addlist/second\n", encoding="utf-8-sig",
        )

    def test_daipoparit_joins_both_folders_on_proxied_client_before_send_window(self):
        self.prepare_daipoparit_folders()
        self.run_case("""
            import asyncio
            from datetime import date, timedelta
            from pathlib import Path
            from unittest.mock import AsyncMock, Mock
            from telethon.tl.types import Channel, PeerChannel
            from telethon.tl.types.chatlists import ChatlistInvite
            import auto_senderNoPrem as s

            account = s.ACCOUNTS[0]
            assert s.GROUPS_DIR == s.BASE_DIR
            assert s.FIRST_DAY_VIEW_ONLY
            client = AsyncMock()
            client.flood_sleep_threshold = 60
            s.TelegramClient = Mock(return_value=client)
            s.wait_for_cycle = AsyncMock(side_effect=asyncio.CancelledError)
            s.join_first_day_groups = AsyncMock()
            s.rest_with_keepalive = AsyncMock()
            def result(first, last):
                peers = [PeerChannel(i) for i in range(first, last)]
                chats = [Channel(i, "group", None, None, access_hash=1) for i in range(first, last)]
                if first == 1:
                    return ChatlistInvite(None, peers, chats, [])
                return s.ChatlistInviteAlready(2, peers, [PeerChannel(1)], chats, [])
            client.side_effect = [result(1, 101), None, result(101, 130), None]
            async def start():
                try:
                    await s.run_sending_cycles(account, client)
                except asyncio.CancelledError:
                    pass
            async def run():
                assert await s.connect_client(account) is client
                assert s.TelegramClient.call_args.kwargs["proxy"][:3] == (s.socks.SOCKS5, "127.0.0.1", 1080)
                await start()
                assert s.wait_for_cycle.await_count == 1
                requests = [c.args[0] for c in client.await_args_list]
                assert [r.slug for r in requests] == ["first", "first", "second", "second"]
                assert [len(r.peers) for r in requests if isinstance(r, s.JoinChatlistInviteRequest)] == [100, 29]
                assert s.load_warmup_activity(account)["joins"] == 129
                assert 10 <= s.rest_with_keepalive.await_args.args[2] <= 60
                await start()
                assert client.await_count == 4
                account["session_name"] = "older"
                Path(s.get_first_day_file(account)).write_text((date.today() - timedelta(days=1)).isoformat())
                await start()
                assert client.await_count == 4
                s.join_first_day_groups.assert_not_awaited()
                account["proxy"] = None
                try:
                    await s.connect_client(account)
                except s.NoProxyError:
                    pass
                else:
                    raise AssertionError("Expected proxy requirement")
                s.TelegramClient.assert_called_once()
            asyncio.run(run())
        """, client="daiPoparit")

    def test_daipoparit_unavailable_folder_does_not_block_second_link(self):
        self.prepare_daipoparit_folders()
        self.run_case("""
            import asyncio
            from datetime import date
            from unittest.mock import AsyncMock
            import auto_senderNoPrem as s

            account = s.ACCOUNTS[0]
            client = AsyncMock(side_effect=[
                s.InviteHashExpiredError(None),
                s.ChatlistInviteAlready(2, [], [], [], []),
            ])
            client.flood_sleep_threshold = 60
            asyncio.run(s.join_first_day_folders(client, account, date.today()))
            assert [c.args[0].slug for c in client.await_args_list] == ["first", "second"]
            assert all(isinstance(c.args[0], s.CheckChatlistInviteRequest) for c in client.await_args_list)
            assert s.load_warmup_activity(account)["joins"] == 0
        """, client="daiPoparit")

    def test_daipoparit_folder_restart_and_flood_wait(self):
        self.prepare_daipoparit_folders()
        self.run_case("""
            import asyncio
            from datetime import date
            from pathlib import Path
            from unittest.mock import AsyncMock
            import auto_senderNoPrem as s
            account = s.ACCOUNTS[0]
            client = AsyncMock()
            client.flood_sleep_threshold = 60
            s.join_folder = AsyncMock(side_effect=[100, s.FloodWaitError(None, capture=900), 29])
            s.rest_with_keepalive = AsyncMock(side_effect=[None, asyncio.CancelledError])
            async def run():
                try:
                    await s.join_first_day_folders(client, account, date.today())
                except asyncio.CancelledError:
                    pass
                assert Path(s.join_wait_file(account)).exists()
                assert 1020 <= s.rest_with_keepalive.await_args.args[2] <= 1080
                s.rest_with_keepalive = AsyncMock()
                await s.join_first_day_folders(client, account, date.today())
                assert 1000 < s.rest_with_keepalive.await_args.args[2] <= 1080
                assert [c.args[2] for c in s.join_folder.await_args_list] == ["first", "second", "second"]
                assert client.flood_sleep_threshold == 60
                assert not Path(s.join_wait_file(account)).exists()
            asyncio.run(run())
        """, client="daiPoparit")

    def test_daipoparit_night_join_before_send_window(self):
        self.run_case("""
            import asyncio
            import auto_senderNoPrem as s
            s.CLIENT_NAME = "daiPoparit"
            s.in_allowed_time = lambda: False
            events = []
            async def join(*args):
                events.append("join")
            async def wait(*args):
                events.append("wait")
                raise asyncio.CancelledError
            s.join_first_day_groups = join
            s.wait_for_cycle = wait
            from pathlib import Path
            from datetime import date, timedelta
            account = s.ACCOUNTS[0]
            def start():
                try:
                    asyncio.run(s.run_sending_cycles(account, None))
                except asyncio.CancelledError:
                    pass
            start()
            assert not Path(s.join_wait_file(account)).exists()
            start()
            assert events == ["join", "wait", "join", "wait"], events
            events.clear()
            Path(s.get_first_day_file(account)).write_text(
                (date.today() - timedelta(days=1)).isoformat()
            )
            start()
            assert events == ["wait"], events
        """)

    def test_daipoparit_skips_unavailable_groups_but_stops_on_account_errors(self):
        self.run_case("""
            import asyncio
            from datetime import date
            from types import SimpleNamespace
            from unittest.mock import AsyncMock, Mock
            from telethon import errors
            import auto_senderNoPrem as s

            names = ["missing", "privatechat", "invalidname", "personal", "pending", "available"]
            s.load_groups = lambda path: names
            s.get_joined_groups = AsyncMock(return_value=[])
            s.rest_with_keepalive = AsyncMock()
            s.log = Mock()
            client = SimpleNamespace(flood_sleep_threshold=60)
            def run():
                asyncio.run(s.join_first_day_groups(client, s.ACCOUNTS[0], date.today()))

            s._do_join = AsyncMock(side_effect=[
                ValueError('No user has "missing" as username'),
                errors.ChannelPrivateError(None),
                errors.UsernameInvalidError(None),
                TypeError("Cannot cast InputPeerUser to any kind of InputChannel."),
                errors.InviteRequestSentError(None),
                None,
            ])
            run()
            assert [c.args[1] for c in s._do_join.await_args_list] == names
            assert s.rest_with_keepalive.await_count == len(names) - 1
            assert "@missing" in s.log.call_args_list[0].args[2]
            assert "@available" in s.log.call_args.args[2]
            for error in (errors.ChannelsTooMuchError(None), errors.PeerFloodError(None),
                          OSError("offline"), ValueError("unexpected")):
                s._do_join = AsyncMock(side_effect=error)
                run()
                assert s._do_join.await_count == 1, error
        """)

    def test_daipoparit_direct_join_limits(self):
        self.run_case("""
            import asyncio
            from datetime import date
            from unittest.mock import AsyncMock
            import auto_senderNoPrem as s
            s.CLIENT_NAME = "daiPoparit"
            s.load_groups = lambda path: ["https://t.me/group" + str(i) for i in range(6)]
            s.get_joined_groups = AsyncMock(return_value=["https://t.me/group0"])
            s.rest_with_keepalive = AsyncMock()
            s._do_join = AsyncMock()
            account = s.ACCOUNTS[0]
            from types import SimpleNamespace
            client = SimpleNamespace(flood_sleep_threshold=60)
            async def run():
                await s.join_first_day_groups(client, account, date.today())
            from unittest.mock import call, patch
            with patch.object(s.random, "randint", side_effect=[10, 60, 35, 18]) as draw:
                asyncio.run(run())
                assert draw.call_args_list == [call(10, 60)] * 4
            expected = ["group" + str(i) for i in range(1, 6)]
            assert [c.args[1] for c in s._do_join.await_args_list] == expected
            assert [c.args[2] for c in s.rest_with_keepalive.await_args_list] == [10, 60, 35, 18]
            s.rest_with_keepalive.reset_mock()
            s._do_join = AsyncMock(side_effect=[s.FloodWaitError(None, capture=900)] + [None]*5)
            asyncio.run(run())
            assert [c.args[1] for c in s._do_join.await_args_list] == ["group1"] + expected
            waits = [c.args[2] for c in s.rest_with_keepalive.await_args_list]
            assert len(waits) == 5 and 1020 <= waits[0] <= 1080, waits
            assert all(10 <= delay <= 60 for delay in waits[1:]), waits
            assert client.flood_sleep_threshold == 60
            s._do_join = AsyncMock(side_effect=s.FloodWaitError(None, capture=900))
            s.rest_with_keepalive = AsyncMock(side_effect=asyncio.CancelledError)
            try:
                asyncio.run(run())
            except asyncio.CancelledError:
                pass
            s.rest_with_keepalive = AsyncMock()
            s._do_join = AsyncMock(side_effect=ValueError("invalid"))
            asyncio.run(run())
            assert 1000 < s.rest_with_keepalive.await_args.args[2] <= 1080
            assert s._do_join.await_count == 1
        """)

    def test_folder_invite_checked_only_on_first_start_even_if_it_times_out(self):
        self.run_case("""
            import asyncio
            from pathlib import Path
            from unittest.mock import AsyncMock

            import auto_senderNoPrem as sender

            account = sender.ACCOUNTS[0]
            Path(sender.FOLDER_INVITE_LINK_FILE).write_text(
                "https://t.me/addlist/test", encoding="utf-8"
            )
            checks = []

            class Client:
                def on(self, event):
                    return lambda callback: callback

                async def __call__(self, request):
                    assert isinstance(request, sender.CheckChatlistInviteRequest)
                    checks.append(request.slug)
                    raise asyncio.TimeoutError

                async def disconnect(self):
                    pass

            async def start():
                sender.rest_with_keepalive = AsyncMock()
                sender.PENDING_REMOVAL.add(account["session_name"])
                await sender.run_connected_account(
                    account, Client()
                )

            asyncio.run(start())
            assert checks == ["test"], checks
            asyncio.run(start())
            assert checks == ["test"], checks
        """)

    def test_sender_holds_lock_until_after_session_deletion(self):
        for removal in ("unauthorized", "zero-sends"):
            with self.subTest(removal=removal):
                self.check_session_deletion(removal)

    def check_session_deletion(self, removal):
        (self.root / "sessions" / "test.session").touch()
        self.run_case("""
            import asyncio
            import sys
            from pathlib import Path
            from unittest.mock import AsyncMock

            import auto_senderNoPrem as sender

            session = Path("sessions/test.session")
            journal = Path("sessions/test.session-journal")
            journal.touch()
            account = sender.ACCOUNTS[0]
            disconnects = []
            authorized = sys.argv[1] == "zero-sends"

            class Client:
                async def is_user_authorized(self):
                    return authorized

                def on(self, event):
                    return lambda callback: callback

                async def disconnect(self):
                    guard = "sessions/test.session"
                    lock_available = sender.acquire_single_instance_lock(guard)
                    if lock_available:
                        sender._INSTANCE_LOCKS.pop(guard).close()
                    disconnects.append(lock_available)
                    session.touch()

            sender.connect_with_retries = AsyncMock(return_value=Client())
            if authorized:
                sender.PENDING_REMOVAL.add(account["session_name"])
                sender.rest_with_keepalive = AsyncMock()
                sender.bulk_join_via_folder_link = AsyncMock()
            asyncio.run(sender.account_sender(account))
            assert not session.exists()
            assert not journal.exists()
            assert disconnects == [False], disconnects
            lock = sender.try_acquire_session_lock(account)
            assert lock is not None
            lock.close()
        """, removal)

    def test_concurrent_messages_share_one_reply_and_retry_failed_reply(self):
        self.run_case("""
            import asyncio
            from types import SimpleNamespace
            from unittest.mock import AsyncMock, MagicMock, Mock
            import auto_senderNoPrem as sender

            async def check():
                callbacks = []
                inbox = MagicMock(account_id=111, record=AsyncMock())
                sender.IncomingReports = Mock(return_value=inbox)
                sender.load_autoreply_text = lambda account: "reply"
                sender.random.uniform = lambda *args: 0
                client = SimpleNamespace(on=lambda event: callbacks.append, send_message=AsyncMock())

                async def receive(user, number):
                    event = SimpleNamespace(is_private=True, chat_id=user, message=number,
                                            get_sender=AsyncMock(return_value=SimpleNamespace(bot=False, id=user)))
                    await callbacks[0](event)

                async def exercise(*args):
                    await asyncio.gather(receive(41, 1), receive(41, 2), receive(42, 3))
                    await receive(41, 4)
                    assert sorted(c.args[0] for c in client.send_message.await_args_list) == [41, 42]
                    client.send_message.reset_mock()
                    client.send_message.side_effect = [ConnectionError(), None]
                    await asyncio.gather(receive(43, 5), receive(43, 6), receive(43, 7))
                    assert client.send_message.await_count == 2
                    assert sorted(c.args[0] for c in inbox.record.await_args_list) == list(range(1, 8))

                sender.run_sending_cycles = exercise
                await sender.run_connected_account(sender.ACCOUNTS[0], client)

            asyncio.run(check())
        """)

    def test_cancellation_does_not_release_lock_before_disconnect(self):
        self.run_case("""
            import asyncio
            from unittest.mock import AsyncMock

            import auto_senderNoPrem as sender
            import join_folder_link as join

            async def check():
                account = sender.ACCOUNTS[0]
                disconnecting = asyncio.Event()
                finish = asyncio.Event()

                class Client:
                    async def disconnect(self):
                        disconnecting.set()
                        await finish.wait()

                sender.connect_client = AsyncMock(return_value=Client())
                worker = asyncio.create_task(join.join_with_account(account, [], 0, False))
                try:
                    await asyncio.wait_for(disconnecting.wait(), timeout=2)
                    worker.cancel()
                    await asyncio.sleep(0)
                    assert not worker.done()
                    assert sender.try_acquire_session_lock(account) is None
                finally:
                    finish.set()
                    await asyncio.gather(worker, return_exceptions=True)
                with sender.try_acquire_session_lock(account) as lock:
                    assert not lock.closed

            asyncio.run(check())
        """)


if __name__ == "__main__":
    unittest.main()
