"""
Массовая конвертация Telegram Desktop tdata в Telethon .session файлы.

Использование:
    accounts/               <- сюда можно свалить что угодно, на любой глубине
        .../tdata/...
        .../какая-то папка/tdata/...
        ...
    python tdata_to_session.py

Папки tdata ищутся рекурсивно на любой глубине вложенности (по наличию
файла key_datas), поэтому не важно как именно организованы вложенные папки.

Если один и тот же аккаунт встречается в нескольких скопированных tdata
(например "Telegram", "Telegram - копия", "Telegram - копия (2)" и т.д.),
он будет обработан только один раз - дубликаты пропускаются по UserId
ещё до подключения к Telegram, без лишних сетевых запросов.

Готовые .session появятся в папке sessions/, файлы называются по номеру
телефона аккаунта.

Уже сконвертированные аккаунты (есть в sessions/converted.json) пропускаются без
подключения - скрипт можно запускать перед каждым стартом рассылки, он обработает
только новые tdata.

Исходники из accounts/ удаляются безвозвратно, как только все аккаунты tdata
сконвертированы или Telegram подтвердил, что их ключ мёртв: иначе после удаления
сессии рассылкой скрипт создал бы её заново. Файлы с паролями (password.txt)
остаются. Посмотреть, что будет удалено: --dry-run.

Если .session аккаунта из converted.json уже нет, исходник удаляется без
подключения, а запись снимается: новая tdata этого аккаунта (повторный вход)
при следующем запуске сконвертируется как обычно.

Прокси — общие с broadcast.py (send3/proxies.txt), см. send3_proxies.py:
аккаунт закрепляется за прокси ещё при конвертации, и рассылка потом идёт
через тот же прокси. Аккаунты, которым не хватило места на прокси
(max_accounts_per_proxy), пропускаются - запусти скрипт ещё раз после того,
как добавишь прокси.

ВАЖНО: версия opentele на PyPI не умеет читать tdata от свежих версий
Telegram Desktop (падает с "No account has been loaded"). Нужно ставить
версию с GitHub, см. requirements.txt.
"""

import argparse
import asyncio
import json
import logging
from pathlib import Path

from opentele.api import UseCurrentSession
from opentele.exception import OpenTeleException
from opentele.td import TDesktop
from opentele.tl import TelegramClient
from telethon.errors import (
    AuthKeyDuplicatedError,
    AuthKeyUnregisteredError,
    RPCError,
    SessionExpiredError,
    SessionRevokedError,
)
from telethon.tl.functions.updates import GetStateRequest

from send3_proxies import PROXY_CAPACITY_EXCEEDED, client_dir, client_kwargs_for_proxy, load_pins, proxy_str
from session_locks import SessionBusyError, SessionLockError, authorization_lock, disconnect_client, session_path_lock

# Исключения opentele наследуются от BaseException, а не Exception,
# поэтому их нужно ловить отдельно, чтобы обычный except Exception их не пропускал.


logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logging.getLogger("telethon").setLevel(logging.WARNING)  # скрыть "Got difference for channel ..."
log = logging.getLogger("tdata2session")

# {UserId: имя сессии} - какие аккаунты уже сконвертированы. Лежит в папке
# сессий, поэтому у каждого клиента свой.
CONVERTED_NAME = "converted.json"

# Что не удаляем вместе с исходником аккаунта: без пароля 2FA не войти заново.
KEEP_FILE_MARKERS = ("password", "пароль", "2fa")


def load_converted(sessions_dir: Path) -> dict[int, str]:
    path = sessions_dir / CONVERTED_NAME
    if not path.exists():
        return {}
    try:
        return {int(k): v for k, v in json.loads(path.read_text(encoding="utf-8")).items()}
    except (json.JSONDecodeError, ValueError):
        return {}


def save_converted(sessions_dir: Path, converted: dict[int, str]) -> None:
    (sessions_dir / CONVERTED_NAME).write_text(
        json.dumps({str(k): v for k, v in converted.items()}, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )


def find_tdata_dirs(root: Path) -> list[Path]:
    """Рекурсивно ищет папки tdata (по наличию файла key_datas) на любой глубине внутри root."""
    if (root / "key_datas").exists():
        return [root]
    return sorted({p.parent for p in root.rglob("key_datas")})


def safe_name(name: str) -> str:
    return "".join(c if (c.isalnum() or c in "+-_") else "_" for c in name)


def source_target(tdata_dir: Path, accounts_dir: Path) -> Path:
    """Самая верхняя папка внутри accounts/, где нет других tdata, кроме этой."""
    target = tdata_dir
    for parent in tdata_dir.parents:
        if parent == accounts_dir or accounts_dir not in parent.parents:
            break
        if find_tdata_dirs(parent) != [tdata_dir]:
            break
        target = parent
    return target


def remove_source(tdata_dir: Path, accounts_dir: Path) -> bool:
    """Удаляет исходник аккаунта и одноимённый .zip, оставляя файлы с паролями.

    Если что-то не удалилось (файл занят), следующий запуск попробует снова.
    """
    target = source_target(tdata_dir, accounts_dir)
    items = sorted(target.rglob("*"), key=lambda p: len(p.parts), reverse=True)
    try:
        for item in items:
            if item.is_file() and not any(m in item.name.lower() for m in KEEP_FILE_MARKERS):
                item.unlink()
        for folder in [*(p for p in items if p.is_dir()), target]:
            if folder != accounts_dir and not any(folder.iterdir()):
                folder.rmdir()
        if target != accounts_dir:
            target.with_name(f"{target.name}.zip").unlink(missing_ok=True)
    except OSError as e:
        log.error("%s: не удалось удалить исходник - %s", target, e)
        return False
    log.info("%s: исходник удалён", target)
    return True


def remove_leftover_tmp(sessions_dir: Path) -> None:
    """Убирает _tmp_*.session, брошенные упавшими запусками: имя у них случайное
    (hash() меняется между процессами), поэтому сами они не перезапишутся."""
    for tmp_file in sessions_dir.glob("_tmp_*.session"):
        try:
            with session_path_lock(tmp_file):
                tmp_file.unlink(missing_ok=True)
            log.info("%s: удалён брошенный временный файл", tmp_file.name)
        except SessionBusyError:
            continue
        except (OSError, SessionLockError) as e:
            log.warning("%s: не удалось удалить - %s", tmp_file.name, e)


async def key_is_dead(client) -> bool:
    """True, только если Telegram прямо ответил, что ключа авторизации больше нет.

    is_user_authorized() отдаёт False на любую RPCError, в том числе на FloodWait.
    """
    try:
        await client(GetStateRequest())
    except (AuthKeyDuplicatedError, AuthKeyUnregisteredError, SessionRevokedError, SessionExpiredError):
        return True
    except RPCError:
        pass
    return False


class Stats:
    def __init__(self) -> None:
        self.converted = 0
        self.duplicates = 0
        self.unauthorized = 0
        self.failed = 0
        self.session_busy = 0
        self.no_proxy = 0
        self.already = 0
        self.removed = 0


async def convert_account(
    account,
    label: str,
    temp_id: int,
    sessions_dir: Path,
    api,
    seen_user_ids: set[int],
    stats: Stats,
    pins,
    converted: dict[int, str],
    gone_user_ids: set[int],
    dry_run: bool = False,
) -> tuple[bool, bool]:
    """Возвращает (было подключение к Telegram - нужна пауза перед следующим;
    исходник этого аккаунта больше не нужен)."""
    # Дедуп по UserId делаем ещё до подключения к Telegram: UserId читается
    # из локальных данных tdata, сеть для этого не нужна.
    if account.UserId and account.UserId in seen_user_ids:
        log.info("%s: дубликат аккаунта (id=%s), пропуск без подключения", label, account.UserId)
        stats.duplicates += 1
        return False, account.UserId in converted

    if account.UserId:
        seen_user_ids.add(account.UserId)

    done_name = converted.get(account.UserId)
    if done_name:
        log.info("%s: уже сконвертирован в %s.session, пропуск", label, done_name)
        stats.already += 1
        if not (sessions_dir / f"{done_name}.session").exists():
            log.info("%s: сессии %s.session больше нет, обратно не создаю", label, done_name)
            gone_user_ids.add(account.UserId)
        return False, True

    if dry_run:
        log.info("%s: [dry-run] будет сконвертирован (id=%s)", label, account.UserId or "?")
        stats.converted += 1
        return False, False

    tmp_file = sessions_dir / f"_tmp_{temp_id}.session"
    try:
        with authorization_lock(getattr(account.authKey, "key", None)), session_path_lock(tmp_file):
            # Номер телефона (имя будущей сессии) до подключения неизвестен, поэтому
            # прокси закрепляется сначала под временным ключом и переносится на номер
            # после get_me(). Если аккаунт уже конвертировался раньше — его прокси
            # находится по UserId.
            pin_name = pins.find_by_user_id(account.UserId) if account.UserId else None
            if pin_name is None:
                pin_name = f"_uid{account.UserId}" if account.UserId else f"_tmp{temp_id}"
            temp_pin = pin_name.startswith("_")
            proxy = pins.assign([pin_name])[pin_name]
            if proxy is PROXY_CAPACITY_EXCEEDED:
                log.warning("%s: не хватило прокси (лимит max_accounts_per_proxy), пропуск", label)
                stats.no_proxy += 1
                return False, False
            if proxy:
                log.info("%s: прокси %s", label, proxy_str(proxy))

            client: TelegramClient = await TelegramClient.FromTDesktop(
                account,
                session=str(tmp_file),
                flag=UseCurrentSession,
                api=api,
                **client_kwargs_for_proxy(proxy),
            )

            # ВАЖНО: внутри try нельзя использовать return - он оборвёт finally и
            # выполнение никогда не дойдёт до очистки tmp-файла ниже. Поэтому только
            # if/else, outcome выставляется, а не возвращается.
            final_name = None
            outcome = "failed"
            try:
                await client.connect()

                if not await client.is_user_authorized():
                    log.warning("%s: сессия не авторизована (аккаунт разлогинен/забанен)", label)
                    outcome = "dead" if await key_is_dead(client) else "unauthorized"
                else:
                    me = await client.get_me()

                    if me.id in seen_user_ids and (not account.UserId or me.id != account.UserId):
                        log.info("%s: дубликат аккаунта (id=%s), пропуск", label, me.id)
                        outcome = "duplicate"
                    else:
                        seen_user_ids.add(me.id)
                        phone = getattr(me, "phone", None)
                        final_name = safe_name(phone) if phone else f"id{me.id}"
                        outcome = "ok"
                        log.info("%s -> OK: id=%s phone=%s username=%s", label, me.id, phone, me.username)
            except AuthKeyDuplicatedError:
                log.warning("%s: AuthKeyDuplicated - ключ авторизации убит Telegram'ом", label)
                outcome = "dead"
            except (Exception, OpenTeleException) as e:
                log.error("%s: ошибка при проверке аккаунта - %s", label, e)
                outcome = "failed"
            finally:
                # Файл сессии нельзя удалить, пока клиент не отключился (Windows держит
                # файл открытым) - поэтому чистим tmp-файл только после disconnect().
                await disconnect_client(client)

            if final_name is None:
                tmp_file.unlink(missing_ok=True)
                # Временное закрепление не нужно; настоящее (найденное по UserId)
                # снимаем, только если аккаунт точно мёртв, а не из-за сетевой ошибки.
                if temp_pin or outcome in ("unauthorized", "dead"):
                    pins.release([pin_name])
                if outcome in ("unauthorized", "dead"):
                    stats.unauthorized += 1
                elif outcome == "duplicate":
                    stats.duplicates += 1
                else:
                    stats.failed += 1
                return True, outcome == "dead" or (outcome == "duplicate" and me.id in converted)

            final_file = sessions_dir / f"{final_name}.session"
            try:
                with session_path_lock(final_file):
                    if not pins.rename(pin_name, final_name, me.id) and proxy:
                        log.warning(
                            "%s: аккаунт %s уже закреплён за другим прокси - дальше будет ходить через него, "
                            "конвертация прошла через %s",
                            label, final_name, proxy_str(proxy),
                        )

                    tmp_file.replace(final_file)
                    stats.converted += 1
                    converted[me.id] = final_name
                    save_converted(sessions_dir, converted)
            except SessionLockError:
                tmp_file.unlink(missing_ok=True)
                if temp_pin:
                    pins.release([pin_name])
                raise
            return True, True
    except SessionLockError as exc:
        if isinstance(exc, SessionBusyError):
            stats.session_busy += 1
        else:
            stats.failed += 1
        log.warning("%s: %s, пропуск", label, exc)
        return False, False


async def process_tdata_dir(
    tdata_dir: Path,
    label_base: str,
    accounts_dir: Path,
    sessions_dir: Path,
    delay: float,
    seen_user_ids: set[int],
    stats: Stats,
    pins,
    converted: dict[int, str],
    forget_user_ids: set[int],
    dry_run: bool = False,
) -> None:
    try:
        tdesk = TDesktop(str(tdata_dir))
    except (Exception, OpenTeleException) as e:
        log.error("%s: не удалось загрузить tdata - %s", label_base, e)
        return

    if not tdesk.isLoaded() or tdesk.accountsCount == 0:
        log.warning("%s: tdata пустая или повреждена", label_base)
        return

    multi = tdesk.accountsCount > 1
    # В одной tdata бывает несколько аккаунтов: удаляем, только если не нужна никому.
    source_done = True
    gone_user_ids: set[int] = set()
    for i, account in enumerate(tdesk.accounts, start=1):
        label = f"{label_base}_{i}" if multi else label_base
        temp_id = f"{abs(hash(str(tdata_dir))) % 10**8}_{i}"
        connected, account_done = await convert_account(
            account, label, temp_id, sessions_dir, tdesk.api, seen_user_ids, stats, pins, converted,
            gone_user_ids, dry_run,
        )
        source_done = source_done and account_done
        if connected:
            await asyncio.sleep(delay)

    if source_done:
        if dry_run:
            log.info("%s: [dry-run] исходник будет удалён: %s", label_base, source_target(tdata_dir, accounts_dir))
        elif remove_source(tdata_dir, accounts_dir):
            stats.removed += 1
            # Снимаем только вместе с исходником, иначе следующий запуск счёл бы
            # оставшуюся tdata новой и создал удалённую сессию заново.
            forget_user_ids |= gone_user_ids
            pins.release([converted[uid] for uid in gone_user_ids])


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--accounts", default=None,
        help="папка с tdata-аккаунтами (по умолчанию accounts/ клиента при --client, иначе ./accounts)",
    )
    parser.add_argument(
        "--sessions", default=None,
        help="папка для .session файлов (по умолчанию sessions/ клиента при --client, иначе ./sessions)",
    )
    parser.add_argument(
        "--client", default=None,
        help="имя клиента из send3/clients/: его прокси, конфиг и папка sessions "
             "(без --client - файлы прямо в send3)",
    )
    parser.add_argument(
        "--delay", type=float, default=1.5, help="пауза между аккаунтами, сек"
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="только посчитать аккаунты и дубликаты локально, без подключения к Telegram",
    )
    args = parser.parse_args()

    base_dir = client_dir(args.client)
    pins = load_pins(base_dir)

    accounts_dir = Path(args.accounts) if args.accounts else (base_dir / "accounts" if args.client else Path("accounts"))
    sessions_dir = Path(args.sessions) if args.sessions else (base_dir / "sessions" if args.client else Path("sessions"))
    sessions_dir.mkdir(parents=True, exist_ok=True)
    if not args.dry_run:
        remove_leftover_tmp(sessions_dir)

    if not accounts_dir.exists():
        log.error("Папка %s не найдена", accounts_dir)
        return

    tdata_dirs = find_tdata_dirs(accounts_dir)
    if not tdata_dirs:
        log.info("В %s нет папок tdata (нет файла key_datas) - конвертировать нечего", accounts_dir)
        return

    log.info("Найдено tdata-папок: %d", len(tdata_dirs))

    seen_user_ids: set[int] = set()
    converted = load_converted(sessions_dir)
    forget_user_ids: set[int] = set()
    stats = Stats()
    for tdata_dir in tdata_dirs:
        try:
            rel = tdata_dir.relative_to(accounts_dir)
            label_base = safe_name("_".join(rel.parts)) or "tdata"
        except ValueError:
            label_base = safe_name(tdata_dir.name) or "tdata"
        await process_tdata_dir(
            tdata_dir, label_base, accounts_dir, sessions_dir, args.delay, seen_user_ids, stats, pins, converted,
            forget_user_ids, args.dry_run,
        )

    # В конце прохода: пока он идёт, запись нужна, чтобы отсеять копии этой же tdata.
    if forget_user_ids:
        for user_id in forget_user_ids:
            del converted[user_id]
        save_converted(sessions_dir, converted)

    if args.dry_run:
        log.info(
            "[dry-run] Готово. Будет сконвертировано: %d, дубликатов: %d, уже сконвертированы: %d",
            stats.converted, stats.duplicates, stats.already,
        )
    else:
        log.info(
            "Готово. Конвертировано: %d, уже были: %d, дубликатов пропущено: %d, неавторизовано: %d, "
            "ошибок: %d, занято сессий: %d, не хватило прокси: %d, удалено исходников: %d. Сессии в %s",
            stats.converted, stats.already, stats.duplicates, stats.unauthorized, stats.failed,
            stats.session_busy, stats.no_proxy, stats.removed, sessions_dir,
        )


if __name__ == "__main__":
    asyncio.run(main())
