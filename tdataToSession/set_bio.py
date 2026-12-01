"""
Массово меняет описание профиля (bio) у всех аккаунтов, для которых есть .session в sessions/.

Использование:
    python set_bio.py                        # текст берётся из bio.txt рядом со скриптом
    python set_bio.py --bio-file my_bio.txt   # или указать другой файл явно
    python set_bio.py --dry-run               # только показать, что будет сделано

Использует тот же API (API.TelegramDesktop), которым были созданы сессии
в tdata_to_session.py - чтобы не подключаться к уже существующим сессиям
под другим "приложением" и не вызывать подозрений у Telegram.

Прокси — общие с broadcast.py (send3/proxies.txt), у каждого аккаунта свой
постоянный, см. send3_proxies.py. Аккаунты, которым не хватило места на
прокси (max_accounts_per_proxy), пропускаются и остаются на месте.
"""

import argparse
import asyncio
import logging
from contextlib import nullcontext
from pathlib import Path

from opentele.api import API
from opentele.tl import TelegramClient
from telethon.errors import FloodWaitError
from telethon.tl.functions.account import UpdateProfileRequest

from send3_proxies import PROXY_CAPACITY_EXCEEDED, client_dir, client_kwargs_for_proxy, load_pins, proxy_str
from session_locks import SessionLockError, disconnect_client, session_lock

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logging.getLogger("telethon").setLevel(logging.WARNING)  # скрыть "Got difference for channel ..."
log = logging.getLogger("set_bio")

MAX_ABOUT_LEN = 70


async def set_bio(session_file: Path, bio: str, dry_run: bool, proxy) -> str:
    label = session_file.stem

    if dry_run:
        log.info("%s: [dry-run] описание будет обновлено", label)
        return "ok"

    if proxy is PROXY_CAPACITY_EXCEEDED:
        log.warning("%s: не хватило прокси (лимит max_accounts_per_proxy), пропуск", label)
        return "no_proxy"
    if proxy:
        log.info("%s: прокси %s", label, proxy_str(proxy))

    client = TelegramClient(str(session_file), api=API.TelegramDesktop, **client_kwargs_for_proxy(proxy))
    try:
        await client.connect()

        if not await client.is_user_authorized():
            log.warning("%s: сессия не авторизована, пропуск", label)
            return "unauthorized"

        await client(UpdateProfileRequest(about=bio))
        log.info("%s: описание обновлено", label)
        return "ok"
    except FloodWaitError as e:
        log.warning("%s: flood wait %d сек, пропуск", label, e.seconds)
        return "failed"
    except Exception as e:
        log.error("%s: ошибка - %s", label, e)
        return "failed"
    finally:
        await disconnect_client(client)


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--sessions", default=None,
        help="папка с .session файлами (по умолчанию sessions/ клиента при --client, иначе ./sessions)",
    )
    parser.add_argument("--bio-file", default=None, help="путь к файлу с текстом описания (по умолчанию - bio.txt в папке скрипта)")
    parser.add_argument("--bio", default=None, help="текст описания напрямую (перекрывает --bio-file)")
    parser.add_argument("--delay", type=float, default=5.0, help="пауза между аккаунтами, сек")
    parser.add_argument(
        "--client", default=None,
        help="имя клиента из send3/clients/: его прокси, конфиг и папка sessions "
             "(без --client - файлы прямо в send3)",
    )
    parser.add_argument(
        "--dry-run", action="store_true", help="только показать список сессий, без подключения к Telegram"
    )
    args = parser.parse_args()

    script_dir = Path(__file__).resolve().parent

    if args.bio is not None:
        bio = args.bio
    else:
        bio_file = Path(args.bio_file) if args.bio_file else script_dir / "bio.txt"
        if not bio_file.exists():
            raise SystemExit(f"Файл {bio_file} не найден. Укажи --bio или --bio-file")
        bio = bio_file.read_text(encoding="utf-8").strip()

    if len(bio) > MAX_ABOUT_LEN:
        raise SystemExit(f"Описание длиннее {MAX_ABOUT_LEN} символов ({len(bio)}). Telegram такое не примет")

    base_dir = client_dir(args.client)
    sessions_dir = Path(args.sessions) if args.sessions else (base_dir / "sessions" if args.client else Path("sessions"))
    session_files = sorted(
        p for p in sessions_dir.glob("*.session")
        if p.is_file() and not p.name.startswith("_tmp_")
    )
    if not session_files:
        log.error("В %s не найдено ни одного .session файла", sessions_dir)
        return

    log.info("Описание: %s", bio)
    log.info("Найдено сессий: %d", len(session_files))

    # В dry-run никуда не подключаемся - и прокси не закрепляем.
    proxy_map = {} if args.dry_run else load_pins(base_dir).assign(session_files)

    results = {"ok": 0, "unauthorized": 0, "failed": 0, "no_proxy": 0}
    for i, session_file in enumerate(session_files, start=1):
        proxy = proxy_map.get(session_file)
        guard = nullcontext() if args.dry_run or proxy is PROXY_CAPACITY_EXCEEDED else session_lock(session_file)
        try:
            with guard:
                outcome = await set_bio(session_file, bio, args.dry_run, proxy)
        except SessionLockError as exc:
            log.warning("%s: %s, пропуск", session_file.stem, exc)
            outcome = exc.status
        results[outcome] = results.get(outcome, 0) + 1
        if not args.dry_run and i < len(session_files):
            await asyncio.sleep(args.delay)

    log.info(
        "Готово. Обновлено: %d, неавторизовано: %d, ошибок: %d, не хватило прокси: %d",
        results["ok"], results["unauthorized"], results["failed"], results["no_proxy"],
    )
    if results.get("session_busy") or results.get("session_lock_error"):
        log.info("Занято сессий: %d, ошибок блокировки: %d",
                 results.get("session_busy", 0), results.get("session_lock_error", 0))


if __name__ == "__main__":
    asyncio.run(main())
