import os
import subprocess
import sys
from pathlib import Path


def profiles(root):
    yield ""
    clients_dir = root / "clients"
    if clients_dir.is_dir():
        for directory in sorted(clients_dir.iterdir()):
            if (directory / "settings.json").is_file():
                yield directory.name


def main():
    root = Path(__file__).resolve().parent
    processes = []
    launch_failed = False
    try:
        for profile in profiles(root):
            label = profile or "main"
            env = {**os.environ, "AUTOSENDER_CLIENT": profile, "AUTOSENDER_CONSOLE_LABEL": label}
            print(f"[{label}] Запуск", flush=True)
            try:
                process = subprocess.Popen(
                    [sys.executable, str(root / "auto_senderNoPrem.py")],
                    cwd=root, env=env, stdin=subprocess.DEVNULL,
                )
            except OSError as error:
                print(f"[{label}] Ошибка запуска: {error}", file=sys.stderr, flush=True)
                launch_failed = True
            else:
                processes.append(process)

        exit_codes = [process.wait() for process in processes]
        return int(launch_failed or any(exit_codes))
    except KeyboardInterrupt:
        # Все процессы получают Ctrl+C от общей консоли. Ждём закрытия сессий.
        for process in processes:
            process.wait()
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
