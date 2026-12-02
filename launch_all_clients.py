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


def disable_console_quick_edit():
    """Keep synchronous console logging from blocking on mouse selection."""
    if os.name != "nt":
        return

    import ctypes
    import msvcrt
    from ctypes import wintypes

    enable_quick_edit_mode = 0x0040
    enable_extended_flags = 0x0080
    console = ctypes.windll.kernel32
    mode = wintypes.DWORD()
    try:
        # The launcher may redirect stdin to a pipe. Open the console itself.
        with open("CONIN$", "rb", buffering=0) as console_input:
            handle = wintypes.HANDLE(msvcrt.get_osfhandle(console_input.fileno()))
            if console.GetConsoleMode(handle, ctypes.byref(mode)):
                console.SetConsoleMode(handle, (mode.value | enable_extended_flags) & ~enable_quick_edit_mode)
    except OSError:
        return  # No attached console.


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
    disable_console_quick_edit()
    root = Path(__file__).resolve().parent
    processes = []
    launch_failed = False
    try:
        for profile in profiles(root):
            label = profile or "main"
            env = {**os.environ, "AUTOSENDER_CLIENT": profile, "AUTOSENDER_CONSOLE_LABEL": label}
            prefix = format_client_label(root, profile, sys.stdout, label)
            print(f"{prefix} Запуск", flush=True)
            try:
                process = subprocess.Popen(
                    [sys.executable, str(root / "auto_senderNoPrem.py")],
                    cwd=root, env=env, stdin=subprocess.DEVNULL,
                )
            except OSError as error:
                prefix = format_client_label(root, profile, sys.stderr, label)
                print(f"{prefix} Ошибка запуска: {error}", file=sys.stderr, flush=True)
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
