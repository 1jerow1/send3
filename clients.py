"""
Несколько клиентов на одном коде.

У каждого клиента своя папка clients/<имя>/ со всем своим:

    clients/<имя>/
        config.json               - api_id/api_hash, тексты, лимиты, отчёты...
        proxies.txt               - прокси этого клиента
        friends.txt               - кому рассылать
        sessions/                 - .session аккаунтов
        accounts/                 - tdata для tdataToSession (конвертируются в sessions/)
        reports/, state.json, sent_friends.json, proxy_assignments.json, ... - создаются сами
        start.bat                 - запуск: конвертация tdata + рассылка

Клиент выбирается флагом --client <имя> у broadcast.py, count_sent.py и
скриптов tdataToSession. Без --client всё работает по-старому — с файлами
прямо в папке send3.

Новый клиент: python new_client.py <имя>
"""

import argparse
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent
CLIENTS_DIR = ROOT_DIR / "clients"


def client_arg(argv: list | None = None) -> str | None:
    """Достаёт --client из командной строки, не мешая остальным аргументам."""
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--client", default=None)
    args, _ = parser.parse_known_args(argv)
    return args.client


def client_dir(name: str | None) -> Path:
    """Папка клиента; без имени — сама папка send3 (старый режим)."""
    if not name:
        return ROOT_DIR
    path = CLIENTS_DIR / name
    if not path.is_dir():
        raise SystemExit(
            f"Клиент '{name}' не найден: нет папки {path}. "
            f"Создать: python new_client.py {name}"
        )
    return path
