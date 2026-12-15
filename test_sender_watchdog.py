import io
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import textwrap
import time
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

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
        while not notice.exists() or watchdog.locked(self.root / "sender_watchdog.lock"):
            self.assertLess(time.monotonic(), deadline)
            time.sleep(0.05)
        self.assertEqual(len(notice.read_text(encoding="utf-8").splitlines()), 1)


class RestartTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.other = self.root / "clients" / "other"
        self.other.mkdir(parents=True)
        self.enterContext(patch.object(watchdog, "ROOT", self.root))
        self.clock = self.enterContext(patch.object(watchdog.time, "monotonic", return_value=0))
        self.real_restart = watchdog.restart_profiles
        self.launch = self.enterContext(patch.object(watchdog, "restart_profiles"))
        self.notify = Mock(return_value=True)
        self.monitor = watchdog.RestartMonitor(self.notify)
        (self.root / "local_defaults.json").write_text("{}")
        (self.other / "settings.json").write_text("{}")
        for path in (self.root, self.other):
            (path / watchdog.RESTART_FLAG).write_text("123")

    def running(self, path):
        handle = self.enterContext((path / "auto_senderNoPrem.lock").open("a+b"))
        self.assertTrue(watchdog.acquire(handle))
        return handle

    def check(self, now):
        self.clock.return_value = now
        return self.monitor.check()

    def test_only_failed_profile_restarts_then_confirms_lock(self):
        self.running(self.root)
        other = self.running(self.other)
        self.check(0)
        other.close()
        self.check(5)
        self.check(64)
        self.launch.assert_not_called()
        self.check(65)
        self.launch.assert_called_once_with({"other"})
        self.running(self.other)
        self.check(70)
        self.assertIn("снова запущен", self.notify.call_args.args[0])
        self.check(500)
        self.launch.assert_called_once()

    def test_rapid_manual_restart_clears_pending_attempt(self):
        main = self.running(self.root)
        self.check(0)
        main.close()
        self.check(5)
        self.running(self.root)
        self.check(10)
        self.check(80)
        self.launch.assert_not_called()

    def test_ctrl_c_disarms_only_current_profile(self):
        self.addCleanup(signal.signal, signal.SIGINT, signal.getsignal(signal.SIGINT))
        signal.signal(signal.SIGINT, signal.default_int_handler)
        main = self.running(self.root)
        watchdog.enable_restart(self.root)
        self.check(0)
        with self.assertRaises(KeyboardInterrupt):
            signal.getsignal(signal.SIGINT)(signal.SIGINT, None)
        main.close()
        self.assertFalse(self.check(5))
        self.check(90)
        self.launch.assert_not_called()
        self.assertTrue((self.other / watchdog.RESTART_FLAG).exists())

    def test_crash_before_first_poll_and_repeated_start_failures(self):
        self.monitor = watchdog.RestartMonitor(self.notify, initial="")
        self.launch.side_effect = OSError()
        self.check(0)
        for t in (60, 120, 180, 240, 300, 1500):
            self.check(t)
        self.assertEqual(self.launch.call_count, 3)
        self.assertIn("ручной запуск", self.notify.call_args.args[0])
        self.assertTrue(all(call.args == ({""},) for call in self.launch.call_args_list))

    def test_skips_test_mode_and_profiles_never_seen(self):
        other = self.running(self.other)
        self.check(0)
        other.close()
        (self.other / "settings.json").write_text('{"send_mode": "mention_test"}')
        self.check(5)
        self.check(65)
        self.launch.assert_not_called()
        self.assertIn("настройки", self.notify.call_args.args[0])

    def test_combined_restart_does_not_depend_on_bot(self):
        handles = [self.running(path) for path in (self.root, self.other)]
        self.notify.return_value = False
        self.check(0)
        for handle in handles:
            handle.close()
        self.check(5)
        self.check(65)
        self.launch.assert_called_once_with({"", "other"})
        self.running(self.root)
        self.running(self.other)
        self.notify.return_value = True
        self.check(125)
        self.assertEqual(self.notify.call_count, 2)

    def test_launcher_receives_only_selected_profiles(self):
        import launch_all_clients

        with (patch.object(launch_all_clients, "__file__", str(self.root / "launch_all_clients.py")),
              patch.dict(os.environ, {"AUTOSENDER_RESTART_PROFILES": '["other"]'}),
              patch.object(subprocess, "Popen") as popen):
            popen.return_value.wait.return_value = 0
            self.assertEqual(launch_all_clients.main(), 0)
            popen.assert_called_once()
            self.assertEqual(popen.call_args.kwargs["env"]["AUTOSENDER_CLIENT"], "other")
            self.assertNotIn("AUTOSENDER_RESTART_PROFILES", popen.call_args.kwargs["env"])

    def test_real_launcher_recovers_only_the_failed_worker(self):
        # Отдельная папка без рабочих конфигов и сессий. Консоль во время теста скрыта.
        import launch_all_clients

        shutil.copyfile(launch_all_clients.__file__, self.root / "launch_all_clients.py")
        (self.root / "auto_senderNoPrem.py").write_text(textwrap.dedent("""
            import os
            from pathlib import Path
            name = os.environ["AUTOSENDER_CLIENT"] or "main"
            Path(name + ".started").touch()
        """), encoding="utf-8")
        real_popen = subprocess.Popen
        workers = []

        def launch(command, **options):
            if os.name == "nt":
                self.assertEqual(options["creationflags"], subprocess.CREATE_NEW_CONSOLE)
                options["creationflags"] = subprocess.CREATE_NO_WINDOW
            self.assertNotIn("AUTOSENDER_WATCH_LAUNCHER", options["env"])
            workers.append(real_popen(command, **options))
            return workers[-1]

        with (patch.object(subprocess, "Popen", launch),
              patch.dict(os.environ, {"AUTOSENDER_WATCH_LAUNCHER": "1"})):
            self.launch.side_effect = self.real_restart
            self.running(self.root)
            other = self.running(self.other)
            self.check(0)
            other.close()
            self.check(5)
            self.check(65)
            self.assertEqual(len(workers), 1)
            self.assertEqual(workers[0].wait(timeout=15), 0)
        self.assertTrue((self.root / "other.started").exists())
        self.assertFalse((self.root / "main.started").exists())
