import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import textwrap
import time
import unittest
from pathlib import Path
from unittest.mock import patch

import sender_watchdog as watchdog


class WatchdogTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)

    def test_only_held_locks_count_including_secondary_profiles(self):
        main = self.root / "auto_senderNoPrem.lock"
        main.touch()
        self.assertFalse(watchdog.sender_running(self.root))
        other = self.root / "clients" / "test" / main.name
        other.parent.mkdir(parents=True)
        with other.open("a+b") as handle:
            self.assertTrue(watchdog.acquire(handle))
            self.assertTrue(watchdog.sender_running(self.root))
            with main.open("a+b") as second:
                self.assertTrue(watchdog.acquire(second))
                self.assertTrue(watchdog.sender_running(self.root))
            self.assertTrue(watchdog.sender_running(self.root))
        self.assertFalse(watchdog.sender_running(self.root))

    def run_watch(self, online, responses):
        now = 0
        attempts = []

        def advance(seconds):
            nonlocal now
            now += seconds
            self.assertLess(now, 300)

        def notify(text):
            attempts.append((now, text))
            return responses.pop(0)

        with patch.object(watchdog.time, "monotonic", lambda: now), patch.object(watchdog.time, "sleep", advance):
            watchdog.watch(lambda: online(now), notify)
        return attempts

    def test_short_restart_resets_grace_period(self):
        attempts = self.run_watch(lambda t: t < 10 or 65 <= t < 80, [True])
        self.assertEqual(len(attempts), 1)
        self.assertEqual(attempts[0][0], 140)
        self.assertIn("остановлен", attempts[0][1])

    def test_retries_after_network_failure(self):
        attempts = self.run_watch(lambda t: t < 5, [False, True])
        self.assertEqual([t for t, _ in attempts], [65, 125])

    def test_delayed_notice_after_recovery_and_next_outage(self):
        attempts = self.run_watch(lambda t: 90 <= t < 140, [False, True, True])
        self.assertEqual([t for t, _ in attempts], [60, 120, 200])
        self.assertIn("снова работает", attempts[1][1])
        self.assertIn("остановлен", attempts[2][1])

    def test_notification_uses_owner_bot_and_never_logs_token(self):
        (self.root / "local_defaults.json").write_text('{"owner_id":123}', encoding="utf-8")
        with (patch.object(watchdog, "ROOT", self.root),
              patch.dict(os.environ, {"AUTOSENDER_PROXY_BOT_TOKEN": "123:secret"}),
              patch.object(watchdog.urllib.request, "urlopen") as bot):
            bot.return_value = io.StringIO('{"ok":true}')
            self.assertTrue(watchdog.notify_owner("test"))
            self.assertEqual(json.loads(bot.call_args.args[0].data), {"chat_id": 123, "text": "test"})
            bot.side_effect = OSError("123:secret")
            with self.assertLogs(level="ERROR") as logs:
                self.assertFalse(watchdog.notify_owner("test"))
            self.assertNotIn("secret", str(logs.output))

    def test_stop_only_notifies_even_with_old_restart_flag(self):
        (self.root / "auto_senderNoPrem.restart").write_text("123", encoding="ascii")
        (self.root / "local_defaults.json").write_text("{}", encoding="utf-8")
        with (patch.object(watchdog, "ROOT", self.root),
              patch.object(sys, "argv", ["sender_watchdog.py", "--watch"]),
              patch.object(watchdog.logging, "basicConfig"),
              patch.object(watchdog, "GRACE_SECONDS", 0),
              patch.object(watchdog.time, "sleep"),
              patch.object(watchdog, "notify_owner", return_value=True) as notify,
              patch.object(subprocess, "Popen") as launch):
            watchdog.main()
            notify.assert_called_once()
            self.assertIn("остановлен", notify.call_args.args[0])
            launch.assert_not_called()

    def test_second_watcher_exits_before_monitoring(self):
        with (patch.object(watchdog, "ROOT", self.root),
              patch.object(sys, "argv", ["sender_watchdog.py", "--watch"]),
              patch.object(watchdog, "watch") as watch,
              (self.root / "sender_watchdog.lock").open("a+b") as handle):
            self.assertTrue(watchdog.acquire(handle))
            watchdog.main()
            watch.assert_not_called()

    def test_background_monitor_survives_abrupt_sender_exit(self):
        # Временная копия не содержит ключей, сообщение всегда уходит в файл.
        shutil.copyfile(watchdog.__file__, self.root / "implementation.py")
        (self.root / "sender_watchdog.py").write_text(textwrap.dedent("""
            import implementation as impl

            def notify(text):
                with open("notices.txt", "a", encoding="utf-8") as file:
                    file.write(text + "\\n")
                return True

            impl.notify_owner = notify
            impl.GRACE_SECONDS = 0.3
            impl.POLL_SECONDS = 0.05
            impl.main()
            # Windows удерживает рабочий каталог даже после освобождения блокировки.
            impl.logging.shutdown()
            impl.os.chdir(impl.ROOT.parent)
            (impl.ROOT / "finished").touch()
        """), encoding="utf-8")
        sender = textwrap.dedent("""
            import os, time
            import implementation as impl

            with open("auto_senderNoPrem.lock", "a+b") as lock:
                assert impl.acquire(lock)
                impl.start_watchdog()
                end = time.monotonic() + 10
                while not impl.locked(impl.ROOT / "sender_watchdog.lock"):
                    assert time.monotonic() < end
                    time.sleep(0.05)
                impl.start_watchdog()
                os._exit(17)
        """)
        result = subprocess.run([sys.executable, "-B", "-c", sender], cwd=self.root, timeout=15)
        self.assertEqual(result.returncode, 17)
        notice = self.root / "notices.txt"
        deadline = time.monotonic() + 10
        while not (self.root / "finished").exists() or watchdog.locked(self.root / "sender_watchdog.lock"):
            self.assertLess(time.monotonic(), deadline)
            time.sleep(0.05)
        self.assertEqual(len(notice.read_text(encoding="utf-8").splitlines()), 1)
