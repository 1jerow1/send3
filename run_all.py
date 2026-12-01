"""
Запускает всех клиентов из clients/ в одном окне.

Для каждого клиента — как его start.bat: сначала tdataToSession (новые tdata из
accounts/ -> sessions/), потом broadcast.py. Каждый клиент работает отдельным
процессом, их вывод сводится в это окно с меткой [имя клиента].

Использование:
    python run_all.py                    # все клиенты из clients/
    python run_all.py basterShop send2   # только перечисленные

Клиенты без единой .session (после конвертации) пропускаются. Ctrl+C
останавливает всех.

Если настроен бот управления (control_bot.json с token), он запускается здесь
же отдельным процессом [bot]; о том, что рассылка клиента остановилась, run_all
сообщает в этого бота (с последними строками вывода). Лаунчер работает,
пока активны клиенты или бот управления.
"""

import os
import subprocess
import sys
import threading
import time
from collections import deque

from bot_alerts import bot_token, esc, send_alert_sync
from clients import CLIENTS_DIR, ROOT_DIR, client_dir

COLORS = ["\033[96m", "\033[93m", "\033[92m", "\033[95m", "\033[94m", "\033[91m"]
RESET = "\033[0m"

_print_lock = threading.Lock()
_procs: set[subprocess.Popen] = set()
_procs_lock = threading.Lock()
_stopping = threading.Event()


def say(tag: str, line: str) -> None:
    message = f"{tag} {line}" if tag else line
    with _print_lock:
        try:
            print(message, flush=True)
        except UnicodeEncodeError:
            encoding = sys.stdout.encoding or "ascii"
            print(message.encode(encoding, "backslashreplace").decode(encoding), flush=True)


def run_step(tag: str, args: list, tail: deque | None = None) -> int:
    """Запускает дочерний python-процесс и пересылает его вывод в это окно.
    В tail (если передан) остаются последние строки — для уведомления о падении."""
    env = dict(os.environ, PYTHONIOENCODING="utf-8", PYTHONUNBUFFERED="1", SEND3_TAGGED_BY_PARENT="1")
    try:
        with _procs_lock:
            if _stopping.is_set():
                return 0
            proc = subprocess.Popen(
                [sys.executable, *args], cwd=ROOT_DIR, env=env,
                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            )
            _procs.add(proc)
    except OSError as exc:
        line = f"Не удалось запустить {args[0]}: {exc}"
        say(tag, line)
        if tail is not None:
            tail.append(line)
        return 1

    try:
        with proc.stdout:
            for raw in proc.stdout:
                line = raw.decode("utf-8", "replace").rstrip()
                say(tag, line)
                if tail is not None:
                    tail.append(line)
        return proc.wait()
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()
        with _procs_lock:
            _procs.discard(proc)


def run_client(name: str, color: str) -> None:
    tag = f"{color}[{name}]{RESET}"
    converter_code = run_step(tag, ["tdataToSession/tdata_to_session.py", "--client", name])
    if _stopping.is_set():
        return
    if converter_code:
        say(tag, f"!!! конвертер завершился с кодом {converter_code}. Если есть готовые .session, использую их.")

    if not any((client_dir(name) / "sessions").glob("*.session")):
        say(tag, "нет ни одной .session - клиент пропущен (положи tdata в accounts\\ или .session в sessions\\)")
        return

    tail: deque = deque(maxlen=8)
    code = run_step(tag, ["broadcast.py", "--client", name], tail)
    if not _stopping.is_set():
        say(tag, f"!!! рассылка клиента остановилась (код {code}) - смотри ошибку выше")
        last = "\n".join(line[-300:] for line in tail)
        send_alert_sync(
            f"🏷 <b>{esc(name)}</b>\n🛑 <b>Рассылка остановилась</b> (код {code}). Последние строки:\n"
            f"<pre>{esc(last[-3000:])}</pre>"
        )


def run_bot() -> None:
    """Бот управления (control_bot.py). Упал после нормальной работы — поднимаем
    снова; упал сразу (уже запущен, нет токена) — не крутим перезапуски."""
    tag = f"{COLORS[-1]}[bot]{RESET}"
    while not _stopping.is_set():
        started = time.monotonic()
        code = run_step(tag, ["control_bot.py"])
        if _stopping.is_set():
            return
        if time.monotonic() - started < 60:
            say(tag, f"!!! бот управления остановился (код {code}) - смотри ошибку выше; без перезапуска")
            return
        say(tag, f"!!! бот управления упал (код {code}) - перезапускаю через 30 сек")
        _stopping.wait(30)


def main() -> None:
    os.system("")  # включает цвета в консоли Windows

    names = sys.argv[1:]
    if not names and CLIENTS_DIR.is_dir():
        names = sorted(p.name for p in CLIENTS_DIR.iterdir() if (p / "config.json").exists())
    if not names:
        raise SystemExit(f"Нет клиентов в {CLIENTS_DIR}. Создать: python new_client.py <имя>")
    for name in names:
        client_dir(name)  # сразу падаем на опечатке в имени

    say("", f"Клиенты: {', '.join(names)}. Остановить всех – Ctrl+C.")
    threads = []
    try:
        if bot_token():
            bot_thread = threading.Thread(target=run_bot, daemon=True)
            bot_thread.start()
            threads.append(bot_thread)
        for i, name in enumerate(names):
            client_thread = threading.Thread(target=run_client, args=(name, COLORS[i % len(COLORS)]), daemon=True)
            client_thread.start()
            threads.append(client_thread)

        while any(thread.is_alive() for thread in threads):
            time.sleep(0.5)
        say("", "Все процессы остановились.")
    except KeyboardInterrupt:
        # Ctrl+C консоль сама шлёт и дочерним процессам — они штатно отключают
        # аккаунты и снимают broadcast.lock. Ждём их, зависших добиваем.
        _stopping.set()
        say("", "Останавливаю дочерние процессы...")
        deadline = time.monotonic() + 20
        with _procs_lock:
            procs = list(_procs)
        for proc in procs:
            try:
                proc.wait(timeout=max(deadline - time.monotonic(), 0.1))
            except (subprocess.TimeoutExpired, KeyboardInterrupt):
                proc.kill()
                proc.wait()
        say("", "Остановлено.")


if __name__ == "__main__":
    main()
