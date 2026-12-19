"""
Создаёт папку нового клиента clients/<имя>/ со всем необходимым.

Использование:
    python new_client.py ivan                 # конфиг-заготовка из send3/config.json
    python new_client.py ivan --from petr     # конфиг-заготовка от клиента petr

После создания обязательно поправь в clients/<имя>/config.json свои для клиента
api_id/api_hash, messages, autoreply_text, report_chat_invite и т.д., заполни
proxies.txt и friends.txt и положи tdata в accounts/ (или .session в sessions/).
Запуск — clients/<имя>/start.bat, все клиенты сразу — start_all.bat.
"""

import argparse
import shutil

from clients import CLIENTS_DIR, ROOT_DIR, client_dir

# Полный путь к send3 и имя клиента прописаны прямо в bat — чтобы его можно было
# скопировать куда угодно (например, на рабочий стол). Переименовал папку
# клиента — поправь CLIENT в его start.bat.
START_BAT = r"""@echo off
set "CLIENT={name}"
title send3 - %CLIENT%

cd /d "{root}"

python tdataToSession\tdata_to_session.py --client "%CLIENT%"

python broadcast.py --client "%CLIENT%"

pause
"""

PROXIES_TXT = """# Прокси этого клиента, по одному на строку:
#   ip:port                     (тип из default_proxy_type в config.json)
#   ip:port:user:pass
#   socks5:ip:port:user:pass    / socks4:... / http:...
#   mtproto:ip:port:secret
"""


def write_start_bat(target, name: str) -> None:
    # cmd читает .bat в OEM-кодировке консоли (cp866) — так не побьётся
    # кириллица в имени клиента или пути.
    with open(target / "start.bat", "w", encoding="oem", newline="\r\n") as f:
        f.write(START_BAT.format(name=name, root=ROOT_DIR))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("name", help="имя клиента (имя папки в clients/)")
    parser.add_argument("--from", dest="source", default=None,
                        help="взять config.json у этого клиента (по умолчанию send3/config.json)")
    args = parser.parse_args()

    if any(c in args.name for c in '\\/:*?"<>|') or args.name.startswith("."):
        raise SystemExit(f"Недопустимое имя клиента: {args.name}")

    target = CLIENTS_DIR / args.name
    if target.exists():
        raise SystemExit(f"Клиент уже существует: {target}")

    source_config = client_dir(args.source) / "config.json"
    if not source_config.exists():
        raise SystemExit(f"Нет конфига-заготовки {source_config}")

    target.mkdir(parents=True)
    for sub in ("sessions", "accounts", "reports"):
        (target / sub).mkdir()
    shutil.copy2(source_config, target / "config.json")
    (target / "proxies.txt").write_text(PROXIES_TXT, encoding="utf-8")
    (target / "friends.txt").write_text("", encoding="utf-8")
    (target / "invitees.txt").write_text("", encoding="utf-8")
    write_start_bat(target, args.name)

    print(f"Клиент создан: {target}")
    print("Дальше:")
    print(f"  1. config.json - поправь api_id/api_hash, messages, autoreply_text, report_chat_invite (сейчас скопирован из {source_config})")
    print("  2. proxies.txt - прокси клиента")
    print("  3. friends.txt – кому рассылать, либо invitees.txt – кого добавить в группу (mode=invite, invite_group)")
    print("  4. accounts/   - папки tdata (или готовые .session в sessions/)")
    print(f"  5. запуск: {target / 'start.bat'}")


if __name__ == "__main__":
    main()
