"""
Проверяет все .session файлы в sessions/ и раскладывает их на рабочие и
нерабочие по отдельным подпапкам.

"Рабочий" аккаунт - авторизован и не забанен/не заморожен/не помечен как
scam/fake/restricted.

Использование:
    python check_accounts.py                # разложить sessions/*.session
    python check_accounts.py --dry-run       # только показать вердикт по каждой сессии

Готовые файлы попадают в:
    sessions/working/   - рабочие аккаунты
    sessions/dead/       - неавторизованные, забаненные, замороженные и т.п.

Сессии с AuthKeyDuplicatedError удаляются сразу: такой ключ уже не заработает.

Использует тот же API (API.TelegramDesktop), которым были созданы сессии
в tdata_to_session.py - чтобы не подключаться к уже существующим сессиям
под другим "приложением" и не вызывать подозрений у Telegram.

Прокси — общие с broadcast.py (send3/proxies.txt), у каждого аккаунта свой
постоянный, см. send3_proxies.py. Аккаунты, которым не хватило места на
прокси (max_accounts_per_proxy), пропускаются и остаются на месте.
"""

import argparse
import asyncio
import json
import logging
import shutil
from contextlib import nullcontext
from pathlib import Path

from opentele.api import API
from opentele.tl import TelegramClient
from telethon.errors import (
    AuthKeyDuplicatedError,
    AuthKeyUnregisteredError,
    FloodWaitError,
    FrozenMethodInvalidError,
    PhoneNumberBannedError,
    RPCError,
    SessionRevokedError,
    UserDeactivatedBanError,
    UserDeactivatedError,
)
from telethon.tl.functions.account import GetAuthorizationsRequest
from telethon.tl.functions.updates import GetStateRequest

from send3_proxies import PROXY_CAPACITY_EXCEEDED, client_dir, client_kwargs_for_proxy, load_pins, proxy_str
from session_locks import SessionLockError, disconnect_client, session_lock, session_path_lock

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logging.getLogger("telethon").setLevel(logging.WARNING)  # скрыть "Got difference for channel ..."
log = logging.getLogger("check_accounts")

BANNED_ERRORS = (
    UserDeactivatedBanError,
    UserDeactivatedError,
    AuthKeyUnregisteredError,
    SessionRevokedError,
    PhoneNumberBannedError,
)


async def check_account(session_file: Path, proxy) -> str:
    """Возвращает одну из категорий: working, unauthorized, key_duplicated, banned, frozen, restricted, failed, no_proxy."""
    label = session_file.stem
    if proxy is PROXY_CAPACITY_EXCEEDED:
        log.warning("%s: не хватило прокси (лимит max_accounts_per_proxy), пропуск", label)
        return "no_proxy"
    if proxy:
        log.info("%s: прокси %s", label, proxy_str(proxy))
    client = TelegramClient(str(session_file), api=API.TelegramDesktop, **client_kwargs_for_proxy(proxy))
    try:
        await client.connect()

        if not await client.is_user_authorized():
            # is_user_authorized() глотает любую RPCError, в том числе AuthKeyDuplicated.
            try:
                await client(GetStateRequest())
            except AuthKeyDuplicatedError:
                raise
            except RPCError:
                pass
            log.warning("%s: не авторизован", label)
            return "unauthorized"

        try:
            me = await client.get_me()
        except BANNED_ERRORS as e:
            log.warning("%s: забанен/деактивирован - %s", label, e)
            return "banned"
        except FrozenMethodInvalidError:
            log.warning("%s: аккаунт заморожен (frozen)", label)
            return "frozen"

        if me is None:
            log.warning("%s: get_me() вернул None", label)
            return "unauthorized"

        if me.deleted:
            log.warning("%s: аккаунт удалён", label)
            return "banned"

        if me.scam or me.fake or me.restricted:
            reasons = ", ".join(r.text for r in (me.restriction_reason or [])) or "без описания"
            log.warning("%s: аккаунт с ограничением (scam=%s fake=%s restricted=%s: %s)",
                        label, me.scam, me.fake, me.restricted, reasons)
            return "restricted"

        # Доп. проверка на frozen: get_me() у part frozen-аккаунтов может
        # проходить, а вот большинство остальных методов - нет.
        try:
            await client(GetAuthorizationsRequest())
        except FrozenMethodInvalidError:
            log.warning("%s: аккаунт заморожен (frozen)", label)
            return "frozen"

        log.info("%s: OK id=%s phone=%s username=%s", label, me.id, me.phone, me.username)
        return "working"
    except AuthKeyDuplicatedError:
        log.warning("%s: AuthKeyDuplicated - ключ авторизации убит Telegram'ом", label)
        return "key_duplicated"
    except FloodWaitError as e:
        log.warning("%s: flood wait %d сек, пропуск", label, e.seconds)
        return "failed"
    except Exception as e:
        log.error("%s: ошибка при проверке - %s", label, e)
        return "failed"
    finally:
        await disconnect_client(client)


def forget_converted(sessions_dir: Path, session_name: str) -> None:
    """Снимает запись из converted.json, чтобы новую tdata этого аккаунта не
    сочли уже сконвертированной и не удалили без конвертации."""
    path = sessions_dir / "converted.json"
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        kept = {k: v for k, v in data.items() if v != session_name}
        if len(kept) != len(data):
            path.write_text(json.dumps(kept, ensure_ascii=False, indent=2), encoding="utf-8")
    except FileNotFoundError:
        pass
    except (OSError, ValueError) as e:
        log.warning("%s: не удалось обновить %s - %s", session_name, path.name, e)


def move_session(session_file: Path, dest_dir: Path, dry_run: bool) -> None:
    if dry_run:
        return
    dest_dir.mkdir(parents=True, exist_ok=True)
    dest = dest_dir / session_file.name
    with session_path_lock(dest):
        if dest.exists():
            dest.unlink()
        shutil.move(str(session_file), str(dest))


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--sessions", default=None,
        help="папка с .session файлами (по умолчанию sessions/ клиента при --client, иначе ./sessions)",
    )
    parser.add_argument("--working-dir", default=None, help="куда переносить рабочие аккаунты (по умолчанию <sessions>/working)")
    parser.add_argument("--dead-dir", default=None, help="куда переносить нерабочие аккаунты (по умолчанию <sessions>/dead)")
    parser.add_argument("--delay", type=float, default=3.0, help="пауза между аккаунтами, сек")
    parser.add_argument(
        "--client", default=None,
        help="имя клиента из send3/clients/: его прокси, конфиг и папка sessions "
             "(без --client - файлы прямо в send3)",
    )
    parser.add_argument(
        "--dry-run", action="store_true", help="только проверить и показать вердикт, файлы не переносить"
    )
    args = parser.parse_args()

    base_dir = client_dir(args.client)
    sessions_dir = Path(args.sessions) if args.sessions else (base_dir / "sessions" if args.client else Path("sessions"))
    working_dir = Path(args.working_dir) if args.working_dir else sessions_dir / "working"
    dead_dir = Path(args.dead_dir) if args.dead_dir else sessions_dir / "dead"

    session_files = sorted(
        p for p in sessions_dir.glob("*.session")
        if p.is_file() and not p.name.startswith("_tmp_")
    )
    if not session_files:
        log.error("В %s не найдено ни одного .session файла", sessions_dir)
        return

    log.info("Найдено сессий: %d", len(session_files))

    pins = load_pins(base_dir)
    proxy_map = pins.assign(session_files)

    results: dict[str, int] = {}
    for i, session_file in enumerate(session_files, start=1):
        proxy = proxy_map[session_file]
        guard = nullcontext() if proxy is PROXY_CAPACITY_EXCEEDED else session_lock(session_file)
        try:
            with guard:
                outcome = await check_account(session_file, proxy)
                if outcome == "working":
                    move_session(session_file, working_dir, args.dry_run)
                elif outcome == "key_duplicated":
                    if not args.dry_run:
                        try:
                            session_file.unlink(missing_ok=True)
                            pins.release([session_file])
                            forget_converted(sessions_dir, session_file.stem)
                            log.info("%s: файл сессии удалён", session_file.stem)
                        except OSError as e:
                            log.error("%s: не удалось удалить файл сессии - %s", session_file.stem, e)
                elif outcome != "no_proxy":
                    move_session(session_file, dead_dir, args.dry_run)
                    # Мёртвому аккаунту прокси больше не нужен - освобождаем место.
                    if outcome in ("unauthorized", "banned") and not args.dry_run:
                        pins.release([session_file])
        except SessionLockError as exc:
            log.warning("%s: %s, пропуск", session_file.stem, exc)
            outcome = exc.status
        results[outcome] = results.get(outcome, 0) + 1
        if outcome == "no_proxy":
            continue
        if not args.dry_run and i < len(session_files):
            await asyncio.sleep(args.delay)

    summary = ", ".join(f"{k}: {v}" for k, v in sorted(results.items()))
    if args.dry_run:
        log.info("[dry-run] Готово. %s", summary)
    else:
        log.info("Готово. %s. Рабочие в %s, остальные в %s", summary, working_dir, dead_dir)


if __name__ == "__main__":
    asyncio.run(main())
