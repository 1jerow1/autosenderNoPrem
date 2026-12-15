import json
import os
import subprocess
import sys
from pathlib import Path


CLIENT_COLORS = (96, 93, 95, 92, 94, 91, 36, 33, 35, 32, 34, 31)


def profiles(root):
    yield ""
    clients_dir = root / "clients"
    if clients_dir.is_dir():
        for directory in sorted(clients_dir.iterdir()):
            if (directory / "settings.json").is_file():
                yield directory.name


def supports_color(stream):
    if not stream.isatty() or os.environ.get("NO_COLOR"):
        return False
    if os.name != "nt":
        return True

    import ctypes
    import msvcrt
    from ctypes import wintypes

    try:
        handle = wintypes.HANDLE(msvcrt.get_osfhandle(stream.fileno()))
    except (OSError, ValueError):
        return False
    console = ctypes.windll.kernel32
    mode = wintypes.DWORD()
    processed_output = 0x0001
    virtual_terminal_processing = 0x0004
    return bool(
        console.GetConsoleMode(handle, ctypes.byref(mode))
        and console.SetConsoleMode(handle, mode.value | processed_output | virtual_terminal_processing)
    )


def format_client_label(root, profile, stream, label=None):
    prefix = f"[{label or profile or 'main'}]"
    if not supports_color(stream):
        return prefix

    index = next((i for i, name in enumerate(profiles(Path(root))) if name.lower() == profile.lower()), 0)
    color = CLIENT_COLORS[index % len(CLIENT_COLORS)]
    return f"\x1b[{color}m{prefix}\x1b[0m"


def main():
    root = Path(__file__).resolve().parent
    selection = os.environ.pop("AUTOSENDER_RESTART_PROFILES", None)
    requested = set(json.loads(selection)) if selection is not None else None
    processes = []
    started = {}
    launch_failed = False
    try:
        for profile in profiles(root):
            if requested is not None and profile not in requested:
                continue
            label = profile or "main"
            env = {
                **os.environ,
                "AUTOSENDER_CLIENT": profile,
                "AUTOSENDER_CONSOLE_LABEL": label,
                "AUTOSENDER_WATCH_LAUNCHER": "1",
            }
            prefix = format_client_label(root, profile, sys.stdout, label)
            print(f"{prefix} Запуск", flush=True)
            try:
                process = subprocess.Popen(
                    [sys.executable, str(root / "auto_senderNoPrem.py")],
                    cwd=root, env=env, stdin=subprocess.PIPE,
                )
            except OSError as error:
                prefix = format_client_label(root, profile, sys.stderr, label)
                print(f"{prefix} Ошибка запуска: {error}", file=sys.stderr, flush=True)
                launch_failed = True
            else:
                processes.append(process)
                started[profile] = process.pid

        exit_codes = [process.wait() for process in processes]
        return int(launch_failed or any(exit_codes))
    except KeyboardInterrupt:
        # При закрытии канала дочерний процесс может выйти раньше обработки Ctrl+C.
        from sender_watchdog import RESTART_FLAG
        for profile, pid in started.items():
            directory = root / "clients" / profile if profile else root
            flag = directory / RESTART_FLAG
            try:
                if flag.read_text(encoding="ascii") == str(pid):
                    flag.unlink(missing_ok=True)
            except FileNotFoundError:
                pass
        return 130
    finally:
        # Закрываем все каналы до ожидания, чтобы дети завершались параллельно.
        for process in processes:
            process.stdin.close()
        for process in processes:
            process.wait()


if __name__ == "__main__":
    raise SystemExit(main())
