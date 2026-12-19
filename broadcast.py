import asyncio
import json
import logging
import logging.handlers
import os
import random
import re
import shutil
import sys
from collections import Counter
from contextlib import ExitStack
from datetime import datetime, timedelta
from pathlib import Path

from telethon import TelegramClient, events, helpers, utils
from telethon.errors import (
    AuthKeyDuplicatedError,
    AuthKeyUnregisteredError,
    ChatWriteForbiddenError,
    FloodWaitError,
    FrozenMethodInvalidError,
    InputUserDeactivatedError,
    PeerFloodError,
    RPCError,
    SessionExpiredError,
    SessionRevokedError,
    UserAlreadyParticipantError,
    UsernameInvalidError,
    UsernameNotOccupiedError,
)
from telethon.tl.functions.account import UpdateStatusRequest
from telethon.tl.functions.channels import ToggleForumRequest
from telethon.tl.functions.contacts import ResolveUsernameRequest
from telethon.tl.functions.help import GetAppConfigRequest
from telethon.tl.functions.messages import (
    CheckChatInviteRequest,
    CreateForumTopicRequest,
    GetForumTopicsRequest,
    ImportChatInviteRequest,
    SendMessageRequest,
    SendReactionRequest,
)
from telethon.tl.functions.updates import GetStateRequest
from telethon.tl.types import InputReplyToMessage, JsonNumber, JsonObject, ReactionEmoji, UpdateMessageID

import account_activity
import bot_alerts
import invitations
import state_backups
from bot_alerts import esc, write_json
from clients import client_arg, client_dir
from proxies import (
    PROXY_CAPACITY_EXCEEDED,
    ProxyPins,
    account_key,
    client_kwargs_for_proxy,
    fetch_proxyline_proxies,
    find_proxyline_entry,
    load_proxies,
    parse_proxyline_date,
    proxy_key,
    proxy_str,
)
from recycle_bin import recycle_files
from session_locks import (
    SessionLockError,
    disconnect_client,
    process_lock,
    session_lock,
    session_path_lock,
)

# Клиент (python broadcast.py --client <имя>): все его файлы — конфиг, прокси,
# сессии, состояние — лежат в clients/<имя>/. Без --client — прямо в send3.
CLIENT = client_arg()
BASE_DIR = client_dir(CLIENT)

FROZEN_DETAIL = "Telegram account is frozen"

REVOKED_SESSION_ERRORS = (
    AuthKeyDuplicatedError,
    AuthKeyUnregisteredError,
    SessionRevokedError,
    SessionExpiredError,
)

# Под run_all.py метку [клиент] к каждой строке ставит он сам.
_tag_client = CLIENT and not os.environ.get("SEND3_TAGGED_BY_PARENT")
logging.basicConfig(
    level=logging.INFO,
    format=f"%(asctime)s [{CLIENT}] [%(levelname)s] %(message)s" if _tag_client
    else "%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("broadcast")
# Telethon на каждый апдейт канала пишет INFO "Got difference for channel ... updates" — глушим.
logging.getLogger("telethon.client.updates").setLevel(logging.WARNING)

# Дублируем лог в файл: logs/broadcast.log, в полночь он переименовывается
# в broadcast.log.YYYY-MM-DD; хранятся последние 30 дней.
LOGS_DIR = BASE_DIR / "logs"
LOGS_DIR.mkdir(exist_ok=True)
_file_handler = logging.handlers.TimedRotatingFileHandler(
    LOGS_DIR / "broadcast.log", when="midnight", backupCount=30, encoding="utf-8",
)
_file_handler.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(message)s"))
logging.getLogger().addHandler(_file_handler)
# Только в файл: в консоль трейсбек и так напечатает стандартный excepthook.
_crash_log = logging.getLogger("broadcast.crash")
_crash_log.propagate = False
_crash_log.addHandler(_file_handler)


def _log_uncaught(exc_type, exc, tb):
    """Падение с трейсбеком тоже попадает в файл, а не только в консоль."""
    if not issubclass(exc_type, KeyboardInterrupt):
        _crash_log.critical("Необработанное исключение", exc_info=(exc_type, exc, tb))
    sys.__excepthook__(exc_type, exc, tb)


sys.excepthook = _log_uncaught

CONFIG_PATH = BASE_DIR / "config.json"
PROXIES_PATH = BASE_DIR / "proxies.txt"
FRIENDS_PATH = BASE_DIR / "friends.txt"
INVITEES_PATH = BASE_DIR / "invitees.txt"
INVITATIONS_PATH = BASE_DIR / state_backups.INVITES
STATE_PATH = BASE_DIR / "state.json"
SENT_PATH = BASE_DIR / "sent_friends.json"
# Счётчик отправленных по дням {"YYYY-MM-DD": N} — для отчёта «дней с >5 сообщений».
DAILY_SENT_PATH = BASE_DIR / "daily_sent.json"
# Ручная поправка к этому счётчику, выставленная командой /days: {"offset": N}.
ACTIVE_DAYS_ADJUST_PATH = BASE_DIR / "active_days_adjust.json"
# Аккаунты на паузе после цикла без единой успешной отправки: {номер: "до когда"}.
NO_SEND_PAUSE_PATH = BASE_DIR / "no_send_pause.json"
# Итоги каждого аккаунта по дням: {номер: {"YYYY-MM-DD": {"sent", "failed"}}}.
# По ним удаляется сессия, которая несколько дней подряд ничего не разослала.
ACCOUNT_DAILY_PATH = BASE_DIR / "account_daily.json"
# Сколько последних дней держим в этом файле (сколько дней подряд можно требовать
# в idle_session_days — больше этого значения оно не поднимается).
ACCOUNT_DAILY_KEEP_DAYS = 14
# Сколько дней подряд без отправок по умолчанию приводит к удалению сессии.
DEFAULT_IDLE_SESSION_DAYS = 1
INVALID_PATH = BASE_DIR / "invalid_friends.json"
REPORT_STATE_PATH = BASE_DIR / "report_state.json"
WARMUP_PATH = BASE_DIR / "warmup_state.json"
ACTIVITY_PATH = BASE_DIR / "account_activity.json"
PROXY_ASSIGN_PATH = BASE_DIR / "proxy_assignments.json"
DEVICE_PROFILES_PATH = BASE_DIR / "device_profiles.json"
AUTOREPLIED_PATH = BASE_DIR / "autoreplied.json"
# Уведомления о входящих в группе отчётов -> кому они: {"chat_id:msg_id":
# {"session", "user_id", "username", "at"}}. По нему ответ реплаем в группе
# уходит человеку от того аккаунта, которому он написал (make_group_reply_handler).
REPLY_MAP_PATH = BASE_DIR / "reply_map.json"
REPORT_TOPICS_PATH = BASE_DIR / "report_topics.json"
# Прокси, об окончании которых уже предупредили: {"ip:port": date_end из Proxyline}.
PROXY_EXPIRY_NOTIFIED_PATH = BASE_DIR / "proxy_expiry_notified.json"
# Получатель, которому аккаунт отправляет прямо сейчас: {номер: {"friend", "at"}}.
# Если процесс убит между отправкой и записью в sent_friends.json, запись здесь
# остаётся, и в следующем цикле получатель помечается отправленным — без повтора.
INFLIGHT_PATH = BASE_DIR / "inflight.json"
# Что уже сообщили в бота управления (control_bot.json): {ключ: {"at", "fp"}} —
# чтобы одна и та же проблема не прилетала каждый цикл (см. alert).
ALERTS_STATE_PATH = BASE_DIR / "alerts_state.json"
LOCK_PATH = BASE_DIR / "broadcast.lock"
SESSIONS_DIR = BASE_DIR / "sessions"
# Живые аккаунты без Telegram Premium не удаляются, а
# откладываются сюда. Вне SESSIONS_DIR, чтобы discover_accounts их не видел.
NO_PREMIUM_DIR = client_dir(None) / "no_premium_sessions"
REPORTS_DIR = BASE_DIR / "reports"
PHOTOS_DIR = BASE_DIR / "photos"

_state_lock = asyncio.Lock()
_sent_lock = asyncio.Lock()
_daily_sent_needs_rebuild = True
_invalid_lock = asyncio.Lock()
_warmup_lock = asyncio.Lock()
_account_daily_lock = asyncio.Lock()
_proxy_assign_lock = asyncio.Lock()
_device_profiles_lock = asyncio.Lock()
_autoreplied_lock = asyncio.Lock()
_topics_lock = asyncio.Lock()
_inflight_lock = asyncio.Lock()

# Ключи "сессия:user_id", по которым автоответ уходит прямо сейчас — чтобы пачка
# сообщений подряд от одного человека не породила несколько автоответов до того,
# как первый запишется в autoreplied.json.
_autoreply_inflight: set = set()

# Чат группы отчётов, закреплённый за каждой сессией после первого резолва —
# чтобы не дёргать ImportChatInviteRequest на каждое входящее сообщение.
_report_chat_cache: dict = {}

# Команды в группе отчётов видят все аккаунты пула разом — здесь (chat_id, msg_id)
# уже обработанных, чтобы команда выполнилась один раз, а не по разу на аккаунт.
_handled_commands: set = set()
_reply_map_lock = asyncio.Lock()

# Кто может управлять ботом командами в группе отчётов (admin_usernames в конфиге).
DEFAULT_ADMIN_USERNAMES = ["alegator228"]


def load_config() -> dict:
    with open(CONFIG_PATH, "r", encoding="utf-8") as f:
        return json.load(f)


PHOTO_EXTENSIONS = {".jpg", ".jpeg", ".png", ".webp"}


def pick_photo() -> Path | None:
    """Случайная картинка из папки photos/ клиента; None, если папки нет или она
    пуста — тогда рассылается просто текст."""
    if not PHOTOS_DIR.is_dir():
        return None
    photos = [
        p for p in PHOTOS_DIR.iterdir()
        if p.is_file() and p.suffix.lower() in PHOTO_EXTENSIONS
    ]
    return random.choice(photos) if photos else None


def pick_message(cfg: dict) -> str:
    variations = cfg.get("messages")
    if variations:
        return random.choice(variations)
    return cfg["message"]


def pick_autoreply_text(cfg: dict) -> str | None:
    """Текст автоответа из конфига: строка или список вариантов (тогда — случайный).

    Пока autoreply_text пуст, возвращает None и автоответ просто не отправляется.
    Обработчик при этом остаётся подключённым, так что текст можно вписать в
    config.json позже — он подхватится на следующем цикле без перезапуска.
    """
    val = cfg.get("autoreply_text")
    if isinstance(val, list):
        variants = [v for v in val if isinstance(v, str) and v.strip()]
        return random.choice(variants) if variants else None
    if isinstance(val, str) and val.strip():
        return val
    return None


def _load_autoreplied() -> dict:
    return load_json_map(AUTOREPLIED_PATH)


def _autoreply_key(session_name: str, user_id: int) -> str:
    return f"{Path(session_name).name}:{user_id}"


async def _mark_autoreplied(session_name: str, user_id: int, username: str | None) -> None:
    async with _autoreplied_lock:
        data = _load_autoreplied()
        data[_autoreply_key(session_name, user_id)] = {
            "at": datetime.now().isoformat(timespec="seconds"),
            "username": username,
        }
        # Пишем через .tmp + атомарный replace, чтобы параллельный обработчик,
        # читающий файл ради дедупа, не наткнулся на обрезанный JSON.
        save_json_map(AUTOREPLIED_PATH, data)


def make_autoreply_handler(session_name: str, pool: dict):
    """Строит обработчик NewMessage(incoming=True) для одного аккаунта.

    На каждое входящее в личке от живого человека (не группы/каналы, не боты,
    не служебные события) пересылает его в группу отчётов — см.
    notify_report_group. Отдельно от этого отвечает ровно один раз на первое
    входящее от того же человека: факт ответа пишется в autoreplied.json
    (ключ «сессия:user_id»), поэтому на последующие сообщения того же человека
    автоответ не шлётся повторно, а в группу отчётов продолжает улетать каждое.
    Автоответы НЕ входят в дневной лимит рассылки.

    Конфиг читается на каждое входящее, а не замыкается один раз — поэтому
    autoreply_text / autoreply_enabled можно менять в config.json на ходу, без
    перезапуска.

    Перед ответом сообщение отмечается прочитанным и на время паузы показывается
    статус «печатает…» — вместо того чтобы текст прилетал мгновенно и без следа
    просмотра, как у бота.
    """
    async def handler(event) -> None:
        try:
            try:
                cfg = load_config()
            except Exception:
                return  # config.json прямо сейчас правят и он невалиден — пропустим
            if cfg.get("mode", "message") != "message" or not event.is_private or event.out:
                return
            sender = await event.get_sender()
            if sender is None or getattr(sender, "bot", False) or getattr(sender, "is_self", False):
                return

            # Внутренние диалоги не должны вызывать автоответ или пересылку в отчёты.
            if account_activity.is_internal_message(cfg.get("account_activity"), pool, sender.id, event.raw_text):
                return

            # Уведомление команды в группу отчётов — на каждое входящее, независимо
            # от того, включён ли автоответ (выключается report_incoming_enabled).
            if cfg.get("report_incoming_enabled", True):
                await notify_report_group(event.client, cfg, session_name, sender, event.text)

            if not cfg.get("autoreply_enabled", True):
                return

            key = _autoreply_key(session_name, sender.id)
            if key in _autoreply_inflight or key in _load_autoreplied():
                return

            text = pick_autoreply_text(cfg)
            if not text:
                log.info(
                    "[%s] Входящее от id=%s, но autoreply_text не задан — не отвечаю",
                    session_name, sender.id,
                )
                return

            _autoreply_inflight.add(key)
            try:
                # Отмечаем входящее прочитанным — человек не отвечает, не открыв чат.
                try:
                    await event.client.send_read_acknowledge(
                        await event.get_input_chat(), max_id=event.message.id
                    )
                except Exception:
                    pass

                # Пауза перед ответом идёт под статусом «печатает…», а не тишиной.
                lo, hi = cfg.get("autoreply_delay_seconds", [2, 15])
                delay = random.uniform(lo, hi)
                try:
                    async with event.client.action(sender.id, "typing"):
                        await asyncio.sleep(delay)
                except Exception:
                    await asyncio.sleep(delay)

                await event.client.send_message(sender.id, text)
                await _mark_autoreplied(session_name, sender.id, getattr(sender, "username", None))
                log.info(
                    "[%s] Автоответ отправлен -> id=%s username=%s",
                    session_name, sender.id, getattr(sender, "username", None),
                )
            finally:
                _autoreply_inflight.discard(key)
        except Exception as e:
            log.error("[%s] Ошибка автоответа: %s", session_name, e)

    return handler


# Ответ @SpamBot о блокировке по жалобам пользователей: после него аккаунт
# уходит на паузу spambot_block_pause_hours (по умолчанию 12 ч).
TOS_BLOCK_PHRASES = (
    "was blocked for violations of the telegram terms of service",
)


def is_tos_block_reply(text: str) -> bool:
    low = text.lower()
    return any(p in low for p in TOS_BLOCK_PHRASES)


def make_bot_reply_handler(session_name: str):
    """Пишет в лог, что ответил аккаунту error_bot (по умолчанию @SpamBot).

    Аккаунт шлёт боту error_message перед рассылкой и после сбоев отправки (см.
    send_to_bot), а в ответе @SpamBot сказано, есть ли у аккаунта спам-ограничение
    и до какого числа. Ответ приходит обычным входящим — ловим его здесь, без
    дополнительных запросов к Telegram. Многострочный текст сводится в одну
    строку, чтобы его было удобно искать в логе. Бот берётся из config.json на
    каждое входящее, так что error_bot можно сменить без перезапуска.
    """
    async def handler(event) -> None:
        try:
            if not event.is_private or event.out:
                return
            try:
                cfg = load_config()
            except Exception:
                return  # config.json прямо сейчас правят и он невалиден — пропустим
            bot_username = cfg.get("error_bot")
            if not bot_username:
                return
            sender = await event.get_sender()
            if sender is None or not getattr(sender, "bot", False):
                return
            if normalize_username(getattr(sender, "username", None) or "") != normalize_username(bot_username):
                return
            text = " ".join((event.raw_text or "").split()) or "[сообщение без текста]"
            log.info("[%s] Ответ %s: %s", session_name, bot_username, text)
            if is_tos_block_reply(text):
                # Аккаунт заблокирован по жалобам: рассылку останавливаем через
                # общую паузу — run_account проверяет её перед каждым сообщением.
                hours = cfg.get("spambot_block_pause_hours", 12)
                until = await set_no_send_pause(session_name, hours, reason="spambot_blocked")
                log.warning(
                    "[%s] %s: аккаунт заблокирован за нарушение ToS — пауза рассылки на %sч, до %s",
                    session_name, bot_username, hours, until.strftime("%d.%m %H:%M"),
                )
        except Exception as e:
            log.error("[%s] Не удалось записать ответ бота: %s", session_name, e)

    return handler


def _load_state() -> dict:
    """Окна лимитов по аккаунтам: {номер: {"window_start", "sent"}}.

    Ключ — имя сессии без пути (account_key). Раньше ключом был полный путь к
    сессии, и при переносе папки или запуске через "d:\\" вместо "D:\\" у
    аккаунтов слетали счётчики; старые ключи-пути читаются и сводятся к имени.

    Читается через load_json_map: при порче файла берётся state.json.bak, а если
    испорчены оба — RuntimeError. Раньше порча молча давала {}, то есть все
    аккаунты считали, что за окно ничего не отправили, и слали полное окно заново.
    """
    raw = load_json_map(STATE_PATH)
    state: dict = {}
    for name, entry in raw.items():
        key = account_key(name)
        prev = state.get(key)
        if prev is None or entry.get("window_start", "") > prev.get("window_start", ""):
            state[key] = entry
    return state


def _window_expired(entry: dict, window_hours: float) -> bool:
    window_start = datetime.fromisoformat(entry["window_start"])
    return datetime.now() - window_start >= timedelta(hours=window_hours)


def seconds_until_window_reset(session_name: str, window_hours: float) -> float:
    entry = _load_state().get(account_key(session_name))
    if not entry:
        return 0.0
    window_start = datetime.fromisoformat(entry["window_start"])
    reset_at = window_start + timedelta(hours=window_hours)
    return max((reset_at - datetime.now()).total_seconds(), 0.0)


def sent_in_window(session_name: str, window_hours: float) -> int:
    entry = _load_state().get(account_key(session_name))
    if not entry or _window_expired(entry, window_hours):
        return 0
    return entry.get("sent", 0)


async def register_sent(session_name: str, window_hours: float) -> int:
    async with _state_lock:
        state = _load_state()
        key = account_key(session_name)
        entry = state.get(key)
        if not entry or _window_expired(entry, window_hours):
            entry = {"window_start": datetime.now().isoformat(), "sent": 0}
        entry["sent"] += 1
        state[key] = entry
        save_json_map(STATE_PATH, state)
        return entry["sent"]


def _load_no_send_pause() -> dict:
    # Через load_json_map (с откатом на .bak): порча файла раньше молча снимала
    # паузы со всех аккаунтов, в том числе с только что пойманных на PeerFlood.
    return load_json_map(NO_SEND_PAUSE_PATH)


def _pause_until(pause: str | dict) -> datetime:
    # Старые записи содержат только дату окончания.
    return datetime.fromisoformat(pause["until"] if isinstance(pause, dict) else pause)


def _active_send_pauses() -> dict:
    now = datetime.now()
    return {account: pause for account, pause in _load_no_send_pause().items() if _pause_until(pause) > now}


def no_send_paused_until(session_name: str) -> datetime | None:
    """До какого времени аккаунт на паузе (None, если паузы нет)."""
    pause = _load_no_send_pause().get(account_key(session_name))
    if not pause:
        return None
    until = _pause_until(pause)
    return until if until > datetime.now() else None


async def set_no_send_pause(session_name: str, hours: float, *, reason: str | None = None) -> datetime:
    async with _state_lock:
        data = _active_send_pauses()
        until = datetime.now() + timedelta(hours=hours)
        expires_at = until.isoformat(timespec="seconds")
        data[account_key(session_name)] = {"until": expires_at, "reason": reason} if reason else expires_at
        save_json_map(NO_SEND_PAUSE_PATH, data)
        return until


def _load_account_daily() -> dict:
    # Повреждённый файл читаем как пустой: потеря учёта лишь отодвигает удаление
    # сессий, а вот ложное удаление из-за кривых данных вернуть нельзя.
    try:
        data = json.loads(ACCOUNT_DAILY_PATH.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return data if isinstance(data, dict) else {}


async def record_account_day(session_name: str, *, sent: int = 0, failed: int = 0) -> None:
    """Прибавляет аккаунту к итогам за сегодня: sent — доставленные сообщения,
    failed — сбои самого аккаунта (PeerFlood, FloodWait, заморозка и т.п.; ошибки
    из-за получателя и обрывы сети сюда не попадают — аккаунт в них не виноват).
    Старше ACCOUNT_DAILY_KEEP_DAYS дней записи выбрасываются."""
    try:
        async with _account_daily_lock:
            data = _load_account_daily()
            today = datetime.now().date()
            keep = {(today - timedelta(days=i)).isoformat() for i in range(ACCOUNT_DAILY_KEEP_DAYS + 1)}
            days = data.get(account_key(session_name), {})
            day = days.setdefault(today.isoformat(), {"sent": 0, "failed": 0})
            day["sent"] += sent
            day["failed"] += failed
            data[account_key(session_name)] = {d: v for d, v in days.items() if d in keep}
            save_json_map(ACCOUNT_DAILY_PATH, data)
    except Exception as e:
        log.error("[%s] Не удалось обновить %s: %s", session_name, ACCOUNT_DAILY_PATH.name, e)


def _load_warmup_state() -> dict:
    """Дата первой отправки по аккаунтам: {номер: "YYYY-MM-DD"}.

    Ключ — имя сессии без пути, как в _load_state; старые ключи-пути сводятся к
    имени, при дублях берётся более ранняя дата. По этой дате считается
    карантин. Читается с откатом на .bak: порча файла раньше давала {} и всем
    аккаунтам заново начинался карантин.
    """
    raw = load_json_map(WARMUP_PATH)
    state: dict = {}
    for name, first_date in raw.items():
        key = account_key(name)
        if key not in state or first_date < state[key]:
            state[key] = first_date
    return state


async def get_account_day_index(session_name: str) -> int:
    """Возвращает, какой это день с первой отправки для аккаунта (0 — первый день).

    Дата первой отправки фиксируется один раз и больше не меняется — от неё
    считается, на каком шаге warmup_schedule сейчас находится аккаунт.
    """
    async with _warmup_lock:
        state = _load_warmup_state()
        key = account_key(session_name)
        first_date_str = state.get(key)
        if not first_date_str:
            first_date_str = datetime.now().date().isoformat()
            state[key] = first_date_str
            save_json_map(WARMUP_PATH, state)
        first_date = datetime.fromisoformat(first_date_str).date()
        return (datetime.now().date() - first_date).days


def warmup_limit(cfg: dict, day_index: int) -> int:
    """Лимит отправок для аккаунта на его day_index-й день по расписанию прогрева.

    warmup_schedule — список [дней_на_этом_шаге, лимит], например
    [[3, 10], [3, 20], [3, 30]] значит: дни 0-2 -> 10, дни 3-5 -> 20,
    дни 6-8 -> 30, дальше — обычный limit_per_account (по умолчанию 40).
    """
    default_limit = cfg.get("limit_per_account", 40)
    schedule = cfg.get("warmup_schedule")
    if not schedule:
        return default_limit
    cumulative_days = 0
    for days_at_step, step_limit in schedule:
        cumulative_days += days_at_step
        if day_index < cumulative_days:
            return step_limit
    return default_limit


def _map_backup_path(path: Path) -> Path:
    return path.with_name(path.name + ".bak")


def load_json_map(path: Path) -> dict:
    """Защищённые файлы проверяются и восстанавливаются в начале цикла."""
    if path.name in state_backups.FILES:
        return state_backups.read_map(path)
    candidates = [p for p in (path, _map_backup_path(path)) if p.exists()]
    for candidate in candidates:
        try:
            text = candidate.read_text(encoding="utf-8")
        except (OSError, UnicodeError) as e:
            log.error("Не удалось прочитать %s: %s", candidate.name, e)
            continue
        if not text.strip():
            log.error("%s пуст", candidate.name)
            continue
        try:
            data = json.loads(text)
        except ValueError as e:
            log.error("%s повреждён: %s", candidate.name, e)
            continue
        if not isinstance(data, dict):
            log.error("%s: ожидался JSON-объект, а не %s", candidate.name, type(data).__name__)
            continue
        if candidate != path:
            log.warning("%s повреждён — использую резервную копию %s", path.name, candidate.name)
        return data
    if candidates:
        raise RuntimeError(
            f"{path.name} и резервная копия нечитаемы — прерываю цикл, "
            "чтобы не разослать сообщения заново"
        )
    return {}


def save_json_map(path: Path, data: dict) -> None:
    """Не затираем исправный .bak нечитаемым или повреждённым файлом."""
    if path.name in state_backups.FILES:
        state_backups.validate(path.name, data)
    backup = _map_backup_path(path)
    if path.exists():
        try:
            old = path.read_bytes()
            if path.name in state_backups.FILES:
                state_backups.decode(path.name, old)
                state_backups.check_history(path, old)
            elif not isinstance(json.loads(old), dict):
                raise ValueError("ожидался JSON-объект")
            state_backups.atomic_bytes(backup, old)
        except (OSError, ValueError, state_backups.BackupError) as e:
            if path.name in state_backups.HISTORIES:
                raise
            log.warning("Не удалось обновить резервную копию %s: %s", backup.name, e)
    if path.name in state_backups.HISTORIES:
        raw = json.dumps(data, ensure_ascii=False, indent=2).encode()
        state_backups.checkpoint_sent(path, raw, datetime.now().date().isoformat())
        state_backups.atomic_bytes(path, raw)
    else:
        write_json(path, data)
        if path.name in state_backups.FILES:
            state_backups.first_snapshot(path, datetime.now().date().isoformat())


def normalize_username(raw: str) -> str:
    """Каноничный вид юзернейма: ровно один @ в начале и нижний регистр.

    Юзернеймы Telegram регистронезависимы, поэтому @Vasya и @vasya — один и тот
    же человек. Без нормализации они считались бы разными и в списке рассылки, и в
    ключах sent_friends.json / invalid_friends.json, то есть одному человеку можно
    было отправить сообщение повторно.
    """
    return "@" + raw.strip().lstrip("@").lower()


def load_sent_friends() -> set:
    return {normalize_username(k) for k in load_json_map(SENT_PATH)}


async def mark_friend_sent(friend: str, session_name: str, *, count_daily: bool = True) -> None:
    """Записывает получателя в sent_friends.json.

    count_daily=False — не прибавлять к дневному счётчику daily_sent.json: так
    помечаются получатели, восстановленные из inflight.json после прерывания,
    когда неизвестно, ушло ли сообщение на самом деле.
    """
    global _daily_sent_needs_rebuild
    friend = normalize_username(friend)
    async with _sent_lock:
        data = {normalize_username(k): v for k, v in load_json_map(SENT_PATH).items()}
        now = datetime.now()
        entry = {"sent_at": now.isoformat(timespec="seconds"), "account": session_name}
        if not count_daily:
            entry["delivery_unknown"] = True
        save_json_map(SENT_PATH, data | {friend: entry})
        if not count_daily:
            return
        try:
            daily = load_daily_sent(sent_history=data)
            today = now.date().isoformat()
            daily[today] = daily.get(today, 0) + 1
            save_json_map(DAILY_SENT_PATH, daily)
        except Exception as e:
            _daily_sent_needs_rebuild = True
            log.error("Не удалось обновить %s: %s", DAILY_SENT_PATH.name, e)


async def set_inflight(session_name: str, friend: str | None) -> None:
    """Отмечает (friend) или снимает (None) получателя, которому аккаунт сейчас шлёт.

    Перед отправкой запись обязательна для защиты от повторов. Сбой очистки
    только логируется: следующая попытка восстановления проверит историю.
    """
    key = account_key(session_name)
    try:
        async with _inflight_lock:
            data = load_json_map(INFLIGHT_PATH)
            if friend is None:
                if data.pop(key, None) is None:
                    return
            else:
                data[key] = {"friend": friend, "at": datetime.now().isoformat(timespec="seconds")}
            save_json_map(INFLIGHT_PATH, data)
    except Exception as e:
        log.error("[%s] Не удалось обновить %s: %s", session_name, INFLIGHT_PATH.name, e)
        if friend is not None:
            raise


async def recover_inflight() -> None:
    """Разбирает inflight.json, оставшийся после прерванного процесса.

    Запись там остаётся, только если процесс убили посреди отправки: между
    send_message и записью в sent_friends.json. Сообщение могло уйти, поэтому
    получателя помечаем отправленным (без счёта в daily_sent.json) — лучше
    недослать одному человеку, чем написать ему дважды.
    """
    async with _inflight_lock:
        data = load_json_map(INFLIGHT_PATH)
        if not data:
            return
        already_sent = load_sent_friends()
        for key, entry in data.items():
            friend = entry.get("friend") if isinstance(entry, dict) else None
            if not isinstance(friend, str) or not friend.strip():
                continue
            username = normalize_username(friend)
            if username in already_sent:
                continue
            await mark_friend_sent(username, key, count_daily=False)
            already_sent.add(username)
            log.warning(
                "[%s] Отправка %s была прервана (%s) — сообщение могло уйти, помечаю "
                "получателя отправленным, повторно не пишу",
                key, friend, entry.get("at"),
            )
        save_json_map(INFLIGHT_PATH, {})


def sending_days_by_account(sent_map: dict) -> dict:
    """{номер аккаунта: множество дат "YYYY-MM-DD", когда он реально отправлял}.

    Строится по sent_friends.json (sent_at + account каждой записи), то есть по
    всей истории, а не по календарю.
    """
    days: dict = {}
    for entry in sent_map.values():
        if not isinstance(entry, dict) or entry.get("delivery_unknown"):
            continue
        account = entry.get("account")
        sent_at = entry.get("sent_at")
        if account and isinstance(sent_at, str):
            days.setdefault(account_key(account), set()).add(sent_at[:10])
    return days


def load_daily_sent(*, sent_history: dict | None = None) -> dict:
    """Сколько сообщений клиент отправил по дням: {"YYYY-MM-DD": N}.

    После запуска и после сбоя записи пересобирается из sent_friends.json.
    При добавлении новой записи вызывающий код передаёт историю до этой записи.
    """
    global _daily_sent_needs_rebuild
    if not _daily_sent_needs_rebuild and (
        DAILY_SENT_PATH.exists() or _map_backup_path(DAILY_SENT_PATH).exists()
    ):
        try:
            return {k: int(v) for k, v in load_json_map(DAILY_SENT_PATH).items()}
        except (RuntimeError, TypeError, ValueError) as e:
            log.error("%s — пересобираю из %s", e, SENT_PATH.name)
    daily: dict = {}
    if sent_history is None:
        sent_history = load_json_map(SENT_PATH)
    for entry in sent_history.values():
        if not isinstance(entry, dict) or entry.get("delivery_unknown"):
            continue
        try:
            day = datetime.fromisoformat(entry["sent_at"]).date().isoformat()
        except (KeyError, TypeError, ValueError):
            continue
        daily[day] = daily.get(day, 0) + 1
    save_json_map(DAILY_SENT_PATH, daily)
    _daily_sent_needs_rebuild = False
    return daily


def count_real_active_days(min_messages: int) -> int:
    """Сколько дней клиент отправил больше min_messages сообщений — по факту, без поправки."""
    return sum(1 for n in load_daily_sent().values() if n > min_messages)


def load_active_days_offset() -> int:
    try:
        return int(load_json_map(ACTIVE_DAYS_ADJUST_PATH).get("offset", 0))
    except (RuntimeError, TypeError, ValueError) as e:
        log.error("Не удалось прочитать %s: %s — считаю без поправки", ACTIVE_DAYS_ADJUST_PATH.name, e)
        return 0


def count_active_days(min_messages: int) -> int:
    """Счётчик для отчёта: фактические дни плюс ручная поправка из /days.

    Поправка хранится разницей, а не числом — поэтому после /days 10 следующие
    активные дни продолжают прибавляться уже к 10.
    """
    return max(0, count_real_active_days(min_messages) + load_active_days_offset())


def load_invalid_friends(min_attempts: int) -> set:
    data = load_json_map(INVALID_PATH)
    return {
        normalize_username(friend) for friend, entry in data.items()
        if entry.get("confirmed") or entry.get("attempts", 0) >= min_attempts
    }


def is_username_not_found(reason: str) -> bool:
    # Однозначная ошибка Telethon "юзернейм не существует" — в отличие от
    # других ValueError (спам-ограничения аккаунта и т.п.), тут не бывает
    # ложных срабатываний, поэтому ждать повторной неудачи не нужно.
    return reason.startswith("No user has ") and reason.endswith(" as username")


def is_permanently_unwritable(error: Exception) -> bool:
    # Получатель закрыл личные сообщения от не-контактов, требует платный
    # приём сообщений или удалил свой аккаунт («The specified user was
    # deleted») — это не зависит от отправляющего аккаунта и не изменится к
    # следующему запуску, поэтому повторные попытки бессмысленны.
    if isinstance(error, (ChatWriteForbiddenError, InputUserDeactivatedError)):
        return True
    return "ALLOW_PAYMENT_REQUIRED" in str(error)


async def ensure_connected(client, session_name):
    if client.is_connected():
        return

    log.warning("[%s] Соединение потеряно, переподключаю...", session_name)

    try:
        await client.connect()

        await client(GetStateRequest())

        log.info("[%s] Переподключение успешно", session_name)

    except Exception as e:
        log.error("[%s] Не удалось переподключиться: %s", session_name, e)
        raise

async def register_invalid(friend: str, reason: str, confirmed: bool = False) -> int:
    # attempts считает, сколько раз подряд не удалось отправить этому получателю.
    # В чёрный список (и в пропуск на следующих циклах) юзер уходит, когда attempts
    # достигает invalid_username_min_attempts — по умолчанию 1, т.е. одной неудачи
    # достаточно и повторно ему уже не пишем. Поднять порог (например, до 2) имеет
    # смысл, только если ValueError при resolve часто вызван спам-ограничением
    # самого аккаунта, а не тем, что юзернейм реально не существует.
    # Исключение — однозначная ошибка "юзернейм не существует" и заведомо
    # неисправимые ошибки отправки (is_permanently_unwritable) — они в бан сразу.
    friend = normalize_username(friend)
    async with _invalid_lock:
        data = {normalize_username(k): v for k, v in load_json_map(INVALID_PATH).items()}
        entry = data.get(friend, {"attempts": 0})
        entry["attempts"] = entry.get("attempts", 0) + 1
        if confirmed or is_username_not_found(reason):
            entry["confirmed"] = True
        entry["last_failed_at"] = datetime.now().isoformat(timespec="seconds")
        entry["last_reason"] = reason
        data[friend] = entry
        save_json_map(INVALID_PATH, data)
        return entry["attempts"]


def discover_accounts() -> list:
    if not SESSIONS_DIR.exists():
        return []
    # _tmp_* — файл tdata_to_session.py в процессе конвертации: подключение к нему
    # параллельно с конвертером может убить ключ (AuthKeyDuplicatedError).
    return sorted(
        str(p.with_suffix("")) for p in SESSIONS_DIR.glob("*.session")
        if not p.name.startswith("_tmp_")
    )


def load_friends(path: Path) -> list:
    if not path.exists():
        return []

    friends = []
    seen = set()
    for raw_line in path.read_text(encoding="utf-8-sig").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        # Дубли ищем без учёта регистра (@Vasya == @vasya), но для поиска и отправки
        # оставляем юзернейм так, как он записан в friends.txt — с исходным регистром.
        key = normalize_username(line)
        if key in seen:
            continue
        seen.add(key)
        friends.append("@" + line.lstrip("@"))
    return friends


def split_friends(friends: list, n: int) -> list:
    chunks = [[] for _ in range(n)]
    for i, friend in enumerate(friends):
        chunks[i % n].append(friend)
    return chunks


def _alert_header() -> str:
    return f"🏷 <b>{esc(CLIENT or 'send3')}</b>\n"


def _alert_fp(fingerprint) -> str:
    return "" if fingerprint is None else json.dumps(fingerprint, ensure_ascii=False, sort_keys=True)


async def alert(text: str, *, key: str | None = None, cooldown_hours: float = 0, fingerprint=None) -> None:
    """Важное уведомление владельцу в бота управления (bot_alerts.py,
    control_bot.json — общий для всех клиентов). Первой строкой — имя клиента.
    Текст — HTML: подставляемое извне экранировать esc().

    С key — повтор той же проблемы не чаще раза в cooldown_hours (0 — больше не
    повторять), пока fingerprint тот же; поменялся (например, без прокси стало не
    3, а 5 аккаунтов) — шлём сразу. resolve_alert(key) сбрасывает: следующая
    такая же проблема придёт без ожидания. Бот не настроен или недоступен —
    только запись в лог, рассылку это не роняет.
    """
    if not bot_alerts.bot_token():
        return
    try:
        now = datetime.now()
        fp = _alert_fp(fingerprint)
        if key:
            prev = load_json_map(ALERTS_STATE_PATH).get(key)
            if prev and prev.get("fp") == fp:
                at = datetime.fromisoformat(prev["at"])
                if cooldown_hours <= 0 or now - at < timedelta(hours=cooldown_hours):
                    return
        if await bot_alerts.send_alert(_alert_header() + text) and key:
            data = load_json_map(ALERTS_STATE_PATH)
            data[key] = {"at": now.isoformat(timespec="seconds"), "fp": fp}
            save_json_map(ALERTS_STATE_PATH, data)
    except Exception as e:
        log.error("Не удалось отправить уведомление в бота управления: %s", e)


async def resolve_alert(key: str, text: str | None = None) -> None:
    """Проблема key прошла: забываем её и, если о ней сообщали, шлём text."""
    if not bot_alerts.bot_token():
        return
    try:
        data = load_json_map(ALERTS_STATE_PATH)
        if key not in data:
            return
        del data[key]
        save_json_map(ALERTS_STATE_PATH, data)
        if text:
            await bot_alerts.send_alert(_alert_header() + text)
    except Exception as e:
        log.error("Не удалось отправить уведомление в бота управления: %s", e)


async def send_to_bot(client: TelegramClient, cfg: dict, account: str, text: str) -> None:
    bot_username = cfg.get("error_bot")
    if not bot_username:
        log.warning("[%s] error_bot не задан в конфиге, пропускаю отправку", account)
        return
    try:
        await ensure_connected(client, account)
        await client.send_message(bot_username, text)
    except Exception as e:
        log.error("[%s] Не удалось отправить сообщение боту %s: %s", account, bot_username, e)


async def notify_error_bot(client: TelegramClient, cfg: dict, account: str, friend, error: Exception) -> None:
    text = cfg.get("error_message", "[{account}] Ошибка рассылки для {friend}: {error}").format(
        account=account, friend=friend, error=error
    )
    await send_to_bot(client, cfg, account, text)


async def warm_up_with_bot(client: TelegramClient, cfg: dict, session_name: str) -> None:
    """Перед началом рассылки сначала пишем боту (например, @SpamBot) и выжидаем паузу.

    Это имитирует поведение живого пользователя, который сначала открывает
    переписку с ботом, и заодно позволяет вручную проверить статус аккаунта
    до того, как он начнёт слать сообщения друзьям.
    """
    bot_username = cfg.get("error_bot")
    if not bot_username:
        return
    text = cfg.get("error_message", "/start")
    wait_seconds = cfg.get("startup_wait_seconds", 60)
    await send_to_bot(client, cfg, session_name, text)
    log.info(
        "[%s] Отправил стартовое сообщение %s, жду %s сек перед началом рассылки",
        session_name, bot_username, wait_seconds,
    )
    await asyncio.sleep(wait_seconds)


async def is_frozen(client: TelegramClient) -> bool:
    try:
        try:
            await client(ResolveUsernameRequest(username="durova"))
            return False
        except (UsernameInvalidError, UsernameNotOccupiedError):
            # Имя может стать недоступным. Тогда проверяем признак заморозки в конфигурации.
            result = await client(GetAppConfigRequest(hash=0))
    except FrozenMethodInvalidError:
        return True
    config = getattr(result, "config", None)
    if not isinstance(config, JsonObject):
        raise ValueError("Telegram не вернул конфигурацию аккаунта")
    return any(
        field.key == "freeze_since_date"
        and isinstance(field.value, JsonNumber)
        and field.value.value > 0
        for field in config.value
    )


def _proxy_str(proxy: dict | None) -> str | None:
    return proxy_str(proxy)


async def assign_proxies(session_names: list, proxies: list, max_per_proxy: int | None = 1,
                         default_type: str = "socks5") -> dict:
    """Закрепляет за каждой сессией постоянный прокси.

    Возвращает {session_name: proxy | None | PROXY_CAPACITY_EXCEEDED}.
    Вся логика — в proxies.ProxyPins: тем же proxy_assignments.json пользуются
    скрипты из tdataToSession/, чтобы аккаунт с конвертации tdata и до рассылки
    выходил с одного и того же прокси.
    """
    pins = ProxyPins(PROXY_ASSIGN_PATH, proxies, max_per_proxy, PROXIES_PATH.name,
                     proxies_path=PROXIES_PATH, default_type=default_type)
    async with _proxy_assign_lock:
        # Файл защищён межпроцессной блокировкой — ждём её не в event loop.
        return await asyncio.to_thread(pins.assign, session_names)


# Пул правдоподобных отпечатков устройства — не претендуют на точное совпадение
# с конкретными прошивками, задача только в том, чтобы 30 аккаунтов не выглядели
# для Telegram одним и тем же клиентом.
_DEVICE_MODELS = [
    "Samsung SM-G998B", "Samsung SM-A536B", "Samsung SM-S911B",
    "Xiaomi M2101K6G", "Xiaomi 22101316G", "Redmi Note 12",
    "POCO X5 Pro", "OnePlus CPH2449", "Google Pixel 7", "Google Pixel 6a",
]
_DEVICE_SYSTEM_VERSIONS = ["SDK 30", "SDK 31", "SDK 32", "SDK 33", "SDK 34"]
_DEVICE_APP_VERSIONS = ["10.9.2", "10.10.0", "10.11.4", "10.12.0", "10.13.1"]
_DEVICE_LANG_CODES = ["ru", "uk"]


def _load_device_profiles() -> dict:
    if not DEVICE_PROFILES_PATH.exists():
        return {}
    try:
        return json.loads(DEVICE_PROFILES_PATH.read_text(encoding="utf-8"))
    except json.JSONDecodeError:
        return {}


async def get_device_profile(session_name: str) -> dict:
    """Отдаёт закреплённый за сессией отпечаток устройства, при первом обращении генерирует.

    Раньше все аккаунты подключались с одинаковым дефолтным отпечатком Telethon
    (тот же device_model/system_version/app_version/lang_code у всех) — для
    антифрод-системы Telegram десятки разных аккаунтов с идентичным «устройством»
    (да ещё и с одного IP) выглядят как одна ферма. Профиль генерируется один раз
    на сессию и больше не меняется — смена отпечатка между запусками сама по себе
    подозрительна, поэтому он живёт в device_profiles.json, а не выбирается заново
    каждый коннект.
    """
    key = Path(session_name).name
    async with _device_profiles_lock:
        profiles = _load_device_profiles()
        if key not in profiles:
            profiles[key] = {
                "device_model": random.choice(_DEVICE_MODELS),
                "system_version": random.choice(_DEVICE_SYSTEM_VERSIONS),
                "app_version": random.choice(_DEVICE_APP_VERSIONS),
                "lang_code": random.choice(_DEVICE_LANG_CODES),
                # Свой сдвиг «тихих часов» — иначе все аккаунты засыпали и
                # просыпались бы в одну и ту же минуту, что для живых людей
                # неестественно. Генерируется один раз и не меняется, как и
                # остальной отпечаток.
                "active_hours_offset_minutes": random.randint(-45, 45),
            }
            write_json(DEVICE_PROFILES_PATH, profiles)
            log.info("[%s] Закреплён отпечаток устройства: %s", key, profiles[key])
        return profiles[key]


def account_hours(cfg: dict, day_index: int) -> dict:
    if day_index < cfg.get("new_account_days", 7) and cfg.get("new_account_active_hours"):
        return {**cfg, "active_hours": cfg["new_account_active_hours"]}
    return cfg


def is_within_active_hours(cfg: dict, device: dict) -> bool:
    """Сейчас ли для этого аккаунта «дневное» время, когда можно слать сообщения.

    Часы задаются в config.json (active_hours: [начало, конец], 24-часовой
    формат). У каждого аккаунта свой закреплённый сдвиг ±45 мин (см.
    get_device_profile), чтобы 30 аккаунтов не засыпали и не просыпались
    синхронно. Если active_hours не задан — ограничения нет (можно слать всегда).
    """
    window = cfg.get("active_hours")
    if not window:
        return True
    start_h, end_h = window

    def in_window(moment: datetime) -> bool:
        hour = moment.hour + moment.minute / 60
        if start_h <= end_h:
            return start_h <= hour < end_h
        return hour >= start_h or hour < end_h  # окно через полночь, напр. 20..6

    # Сдвиг аккаунта только сужает окно: и по реальным часам, и по сдвинутым
    # должно быть «день» — иначе аккаунт с отрицательным сдвигом слал бы раньше
    # active_hours[0] и позже active_hours[1].
    now = datetime.now()
    offset_min = device.get("active_hours_offset_minutes", 0)
    return in_window(now) and in_window(now - timedelta(minutes=offset_min))


async def auth_is_revoked(client: TelegramClient, session_name: str) -> bool:
    """True, только если Telegram прямо ответил, что авторизации у сессии больше нет.

    is_user_authorized() для этого не годится: он отдаёт False на любую RPCError
    (FloodWait и т.п.), а True кэширует навсегда. Файл сессии удаляется безвозвратно,
    поэтому всё, кроме однозначного ответа, сессию не приговаривает. Сетевые ошибки
    пробрасываются вызывающему.
    """
    try:
        await client(GetStateRequest())
    except REVOKED_SESSION_ERRORS:
        return True
    except FrozenMethodInvalidError:
        raise
    except RPCError as e:
        log.warning("[%s] Проверка авторизации не дала ответа: %s", session_name, e)
    return False


async def delete_dead_session(session_name: str, *, recycle: bool = False) -> bool:
    """Удаляет файл нерабочей сессии и освобождает её место на прокси.

    Клиент к этому моменту должен быть отключён — иначе в Windows файл занят.
    Если удалить не вышло, сессия останется и попадёт сюда снова в следующем цикле.
    """
    session_file = Path(f"{session_name}.session")
    try:
        if recycle:
            # Переносим .session последней, чтобы при сбое её нашёл следующий цикл.
            files = [Path(f"{session_file}{suffix}") for suffix in ("-journal", "-wal", "-shm")]
            files.append(session_file)
            recycle_files([path for path in files if path.exists()])
        else:
            session_file.unlink(missing_ok=True)
            Path(f"{session_file}-journal").unlink(missing_ok=True)
    except OSError as e:
        log.error("[%s] Не удалось удалить файл сессии: %s", session_name, e)
        return False
    async with _proxy_assign_lock:
        # Файл защищён межпроцессной блокировкой — ждём её не в event loop.
        await asyncio.to_thread(ProxyPins(PROXY_ASSIGN_PATH, []).release, [session_name])
    forget_converted(session_name)
    if recycle:
        log.warning("[%s] Файл сессии отправлен в корзину", session_name)
    else:
        log.warning("[%s] Нерабочая сессия — файл удалён", session_name)
    return True


async def move_session_aside(session_name: str, target_dir: Path) -> bool:
    """Переносит файл сессии в target_dir и освобождает её место на прокси.

    Для живых аккаунтов, которые не годятся для рассылки (нет Premium): сессия
    сохраняется для других целей, но из sessions/ уходит и больше не подключается.
    Клиент к этому моменту должен быть отключён — иначе в Windows файл занят.
    """
    session_file = Path(f"{session_name}.session")
    journal = Path(f"{session_file}-journal")
    try:
        target_dir.mkdir(parents=True, exist_ok=True)
        target = target_dir / session_file.name
        if target.exists():
            # Не затираем ранее отложенную сессию с тем же именем.
            target = target_dir / f"{session_file.stem}_{datetime.now():%Y%m%d_%H%M%S}.session"
        with session_path_lock(target):
            shutil.move(str(session_file), str(target))
            if journal.exists():
                shutil.move(str(journal), str(target.with_name(target.name + "-journal")))
    except (OSError, SessionLockError) as e:
        log.error("[%s] Не удалось перенести файл сессии: %s", session_name, e)
        return False
    async with _proxy_assign_lock:
        await asyncio.to_thread(ProxyPins(PROXY_ASSIGN_PATH, []).release, [session_name])
    forget_converted(session_name)
    log.warning("[%s] Сессия перенесена в %s", session_name, target)
    return True


def forget_converted(session_name: str) -> None:
    """Снимает запись из sessions/converted.json (её ведёт tdata_to_session.py):
    иначе новую tdata этого аккаунта сочли бы уже сконвертированной и удалили."""
    path = SESSIONS_DIR / "converted.json"
    name = Path(session_name).name
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        kept = {k: v for k, v in data.items() if v != name}
        if len(kept) != len(data):
            path.write_text(json.dumps(kept, ensure_ascii=False, indent=2), encoding="utf-8")
    except FileNotFoundError:
        pass
    except (OSError, ValueError) as e:
        log.warning("[%s] Не удалось обновить %s: %s", session_name, path.name, e)


async def connect_account(cfg: dict, session_name: str, proxy: dict | None) -> dict:
    """Подключается к аккаунту и проверяет, что он рабочий (авторизован и не заморожен).

    Проверка выполняется до распределения друзей и прокси, чтобы под замороженные
    или неавторизованные аккаунты не резервировались получатели и прокси впустую.
    """
    result = {"session_name": session_name, "proxy": proxy, "client": None, "status": "ok"}

    device = await get_device_profile(session_name)
    client = TelegramClient(
        session_name,
        cfg["api_id"],
        cfg["api_hash"],
        # Аккаунт теперь висит на связи весь процесс (для автоответа между
        # циклами), поэтому нужен бесконечный авто-реконнект: обрыв прокси в
        # простое не должен насовсем ронять клиента.
        connection_retries=None,
        retry_delay=cfg.get("reconnect_retry_delay_seconds", 5),
        auto_reconnect=True,
        # Закреплённый за сессией отпечаток устройства — иначе все аккаунты
        # выглядят для Telegram одним и тем же клиентом (см. get_device_profile).
        device_model=device["device_model"],
        system_version=device["system_version"],
        app_version=device["app_version"],
        lang_code=device["lang_code"],
        system_lang_code=device["lang_code"],
        **client_kwargs_for_proxy(proxy),
    )
    if proxy:
        log.info("[%s] Использую прокси %s %s:%s", session_name, proxy["type"], proxy["addr"], proxy["port"])

    async def _do_connect() -> dict:
        # Подключаемся без запроса телефона
        await client.connect()

        # Если сессия не авторизована — пропускаем её
        if not await client.is_user_authorized():
            log.critical("[%s] Сессия не авторизована, пропускаю", session_name)
            revoked = await auth_is_revoked(client, session_name)
            result["status"] = "auth_failed"
            result["error_detail"] = "Session is not authorized"
            result["delete_session"] = revoked
            return result

        me = await client.get_me()
        log.info("[%s] Авторизован как: id=%s username=%s phone=%s",
                session_name, me.id, me.username, me.phone)

        try:
            frozen = await is_frozen(client)
        except REVOKED_SESSION_ERRORS:
            raise
        except Exception as e:
            log.error("[%s] Ошибка проверки аккаунта: %s", session_name, e)
            result["status"] = "check_failed"
            result["error_detail"] = str(e)
            return result

        if frozen:
            result["status"] = "frozen"
            result["error_detail"] = FROZEN_DETAIL
            return result

        if not me.premium:
            log.warning("[%s] Аккаунт без Telegram Premium — сессия будет перенесена в %s",
                        session_name, NO_PREMIUM_DIR.name)
            result["status"] = "no_premium"
            result["error_detail"] = "Account has no Telegram Premium (moved aside)"
            result["move_session"] = True
            return result

        result["client"] = client
        result["me"] = me
        return result

    connect_timeout = cfg.get("connect_timeout_seconds", 30)
    connected = False
    try:
        await asyncio.wait_for(_do_connect(), timeout=connect_timeout)
        connected = result["client"] is not None
        return result
    except asyncio.TimeoutError:
        # Один зависший прокси/аккаунт не должен блокировать asyncio.gather() в
        # main() навсегда — без таймаута рассылка для остальных аккаунтов вообще
        # не стартует, пока не отвалится именно этот один.
        log.critical("[%s] Подключение зависло дольше %s сек, пропускаю", session_name, connect_timeout)
        result["status"] = "connect_timeout"
        result["error_detail"] = f"Connection did not complete within {connect_timeout}s"
        return result
    except FrozenMethodInvalidError:
        result["status"] = "frozen"
        result["error_detail"] = FROZEN_DETAIL
        return result
    except AuthKeyDuplicatedError as e:
        log.critical("[%s] AuthKeyDuplicated — ключ авторизации убит Telegram'ом", session_name)
        result["status"] = "auth_key_duplicated"
        result["error_detail"] = str(e)
        result["delete_session"] = True
        return result
    except Exception as e:
        log.critical("[%s] Не удалось подключиться: %s", session_name, e)
        result["status"] = "auth_failed"
        result["error_detail"] = str(e)
        # Ключ убит Telegram'ом (в т.ч. «used under two different IP addresses»):
        # иногда ошибка приходит не как AuthKeyDuplicatedError, а обёрнутой в общее
        # исключение — сессия всё равно мёртвая, без удаления она вечно висит в CRITICAL.
        result["delete_session"] = (
            isinstance(e, REVOKED_SESSION_ERRORS)
            or "used under two different IP addresses" in str(e)
        )
        return result
    finally:
        if not connected:
            await disconnect_client(client)


def skipped_account_stats(result: dict) -> dict:
    stats = {
        "session_name": result["session_name"],
        "proxy": _proxy_str(result["proxy"]),
        "status": result["status"],
        "sent_this_run": 0,
        "errors": 0,
        "peer_flood_events": 0,
    }
    if "error_detail" in result:
        stats["error_detail"] = result["error_detail"]
    return stats


async def run_account(
    cfg: dict, session_name: str, client: TelegramClient, friends: list, proxy: dict | None,
    warmup_day_index: int = 0,
) -> dict:
    """Рассылка одного аккаунта за цикл.

    warmup_day_index — сколько разных дней (до сегодняшнего) аккаунт реально
    отправлял; по нему выбирается ступень warmup_schedule (см. run_cycle).
    """
    stats = {
        "session_name": session_name,
        "proxy": _proxy_str(proxy),
        "status": "ok",
        "sent_this_run": 0,
        "errors": 0,
        "peer_flood_events": 0,
    }

    try:
        day_index = await get_account_day_index(session_name)

        # Карантин нового аккаунта: quarantine_days с момента первого коннекта
        # рассылка вообще не стартует — аккаунт просто на связи (автоответ и
        # приём входящих работают), без единого исходящего к незнакомцам. Свежий
        # аккаунт, который в первую же минуту после появления пишет боту и тут же
        # начинает слать чужим людям, — один из самых явных признаков фермы.
        quarantine_days = cfg.get("quarantine_days", 2)
        if day_index < quarantine_days:
            log.info(
                "[%s] Карантин: аккаунт впервые на связи %s дн. назад, рассылка начнётся через "
                "%s дн. (quarantine_days=%s) — пока только на связи, автоответ работает",
                session_name, day_index, quarantine_days - day_index, quarantine_days,
            )
            stats["status"] = "quarantine"
            return stats

        # Тихие часы: ночью (по своему сдвигу) аккаунт вообще не начинает
        # рассылку в этом цикле — ни боту не пишет, ни друзьям. Живой человек не
        # шлёт сообщения десятками в 3 часа ночи каждую ночь без исключений.
        device = await get_device_profile(session_name)
        # Первую неделю (new_account_days с первого подключения, по календарю, как
        # карантин) аккаунт шлёт только в узкое окно new_account_active_hours,
        # дальше — в обычное active_hours.
        hours_cfg = account_hours(cfg, day_index)
        if not is_within_active_hours(hours_cfg, device):
            log.info(
                "[%s] Сейчас вне активных часов (active_hours=%s, сдвиг %+d мин, день аккаунта %s) — "
                "рассылку в этом цикле не начинаю",
                session_name, hours_cfg.get("active_hours"), device.get("active_hours_offset_minutes", 0),
                day_index,
            )
            stats["status"] = "quiet_hours"
            return stats

        # Ступень прогрева — по числу дней, когда аккаунт реально отправлял, а не
        # по календарю: раньше аккаунт, который неделю простоял (компьютер выключен,
        # пауза), возвращался сразу с полным лимитом, перепрыгнув прогрев.
        limit = warmup_limit(cfg, warmup_day_index)
        window_limit = limit if cfg.get("rolling_limit_per_account") is not None else None
        window_hours = cfg.get("rolling_limit_window_hours", 12)
        log.info(
            "[%s] День прогрева: %s (дней с отправками до сегодня), лимит на сегодня: %s",
            session_name, warmup_day_index, limit,
        )
        wait_after_error = cfg.get("wait_after_error_seconds", 90)
        # FloodWait дольше этого не пересиживаем внутри цикла: run_cycle ждёт
        # все аккаунты (asyncio.gather), и один аккаунт с FloodWait на несколько
        # часов держал бы весь цикл и дневной отчёт. Вместо этого — пауза рассылки
        # аккаунта ровно на время FloodWait.
        max_flood_wait_in_cycle = cfg.get("max_flood_wait_in_cycle_seconds", 600)
        flood_wait_pause_seconds = None
        delay_min, delay_max = cfg.get("delay_between_messages_seconds", [15, 40])
        invalid_min_attempts = cfg.get("invalid_username_min_attempts", 1)
        # Старый ключ max_consecutive_bot_errors оставлен как fallback для
        # обратной совместимости с уже написанными конфигами.
        max_consecutive_failures = cfg.get(
            "max_consecutive_failures", cfg.get("max_consecutive_bot_errors", 50)
        )
        consecutive_failures = 0
        username_invalid_pause = cfg.get("username_invalid_pause_seconds", 2)

        async def note_failure(friend, error, *, notify: bool) -> bool:
            """Считает неудачные отправки подряд; сбрасывается при первой успешной.

            Если notify=True — уведомляет об ошибке error_bot (аккаунт, который не
            может писать вообще, иначе слал бы боту уведомление на каждого друга до
            конца списка впустую). Возвращает True, когда подряд накопилось
            max_consecutive_failures неудач — аккаунт пора отключить на этот запуск.
            """
            nonlocal consecutive_failures
            if notify:
                await notify_error_bot(client, cfg, session_name, friend, error)
                print(f"[{session_name}] Уведомил бота об ошибке для {friend}: {error}")
            consecutive_failures += 1
            if consecutive_failures >= max_consecutive_failures:
                stats["status"] = "too_many_consecutive_errors"
                log.critical(
                    "[%s] %s неудач подряд без единой успешной отправки — отключаю аккаунт на этот запуск",
                    session_name, consecutive_failures,
                )
                return True
            return False

        if window_limit is not None and sent_in_window(session_name, window_hours) >= window_limit:
            wait_seconds = seconds_until_window_reset(session_name, window_hours)
            log.warning(
                "[%s] За последние %sч отправлено %s/%s — лимит исчерпан. Пропускаю рассылку для "
                "этого аккаунта в этом цикле (~%s сек до сброса окна); аккаунт остаётся на связи, "
                "автоответ работает, отправка возобновится сама на одном из следующих циклов.",
                session_name, window_hours, sent_in_window(session_name, window_hours), window_limit,
                int(wait_seconds),
            )
            stats["status"] = "window_limit"
            return stats

        # Без текста рассылки pick_message падал бы KeyError на каждом друге:
        # 50 «сбоев аккаунта», 50 сообщений боту и пауза — из-за опечатки в конфиге.
        if not cfg.get("messages") and not cfg.get("message"):
            log.critical(
                "[%s] В config.json не задан текст рассылки (messages или message) — "
                "рассылку не начинаю", session_name,
            )
            stats["status"] = "no_message"
            return stats

        await warm_up_with_bot(client, cfg, session_name)

        sent = 0
        total_sent = 0
        attempts = 0
        paused_by_bot = False
        for friend in friends:
            # Пауза могла появиться уже во время рассылки: её ставит обработчик
            # ответа @SpamBot (блокировка за нарушение ToS, см. make_bot_reply_handler).
            # Ответ на стартовый /start приходит, пока идёт ожидание в
            # warm_up_with_bot, — поэтому проверка и перед первым сообщением.
            paused_until = no_send_paused_until(session_name)
            if paused_until:
                log.warning("[%s] Аккаунт поставлен на паузу до %s — останавливаю рассылку",
                            session_name, paused_until.strftime("%d.%m %H:%M"))
                stats["status"] = "spambot_blocked"
                paused_by_bot = True
                break
            if sent >= limit:
                log.info("[%s] Достигнут лимит отправок за запуск (%s), останавливаюсь", session_name, limit)
                break
            # Цикл мог начаться днём и затянуться до ночи — проверяем перед каждым сообщением.
            if not is_within_active_hours(hours_cfg, device):
                log.info("[%s] Наступили тихие часы (active_hours=%s) — останавливаю рассылку",
                         session_name, hours_cfg.get("active_hours"))
                break

            attempts += 1
            # Отметка «шлю этому получателю» — переживёт убитый процесс (см.
            # recover_inflight). Следующий друг её перезаписывает, после цикла она
            # снимается, так что получатель, которому отправка просто не удалась,
            # повторится как обычно.
            await set_inflight(session_name, friend)
            try:
                await asyncio.wait_for(
                    ensure_connected(client, session_name), timeout=cfg.get("connect_timeout_seconds", 30)
                )
                photo = pick_photo()
                if photo:
                    await client.send_file(friend, photo, caption=pick_message(cfg))
                else:
                    await client.send_message(friend, pick_message(cfg))
                sent += 1
                total_sent += 1
                consecutive_failures = 0
            except FrozenMethodInvalidError:
                stats["errors"] += 1
                stats["status"] = "frozen"
                log.critical(
                    "[%s] Аккаунт заморожен (frozen) Telegram'ом во время рассылки — останавливаю аккаунт",
                    session_name,
                )
                await record_account_day(session_name, failed=1)
                await alert(
                    f"🧊 <b>Аккаунт заморожен Telegram'ом</b>: <code>{esc(account_key(session_name))}</code> — "
                    "рассылка с него остановлена.",
                    key=f"frozen:{account_key(session_name)}",
                )
                stats["sent_this_run"] = total_sent
                await set_inflight(session_name, None)
                return stats
            except REVOKED_SESSION_ERRORS as e:
                stats["errors"] += 1
                stats["status"] = "auth_key_duplicated" if isinstance(e, AuthKeyDuplicatedError) else "auth_revoked"
                stats["delete_session"] = True
                stats["error_detail"] = type(e).__name__
                stats["sent_this_run"] = total_sent
                await set_inflight(session_name, None)
                log.critical(
                    "[%s] Telegram подтвердил потерю авторизации (%s), останавливаю рассылку аккаунта",
                    session_name, type(e).__name__,
                )
                return stats
            except ValueError as e:
                stats["errors"] += 1
                reason = str(e)
                # Своя переменная: attempts — счётчик попыток аккаунта за цикл, его
                # нельзя затирать числом неудач по этому получателю.
                invalid_attempts = await register_invalid(friend, reason)
                if is_username_not_found(reason):
                    log.error(
                        "[%s] Юзернейм %s не существует: %s — сразу в чёрный список, пропускаю без паузы",
                        session_name, friend, e,
                    )
                else:
                    log.error(
                        "[%s] Некорректный получатель %s: %s — попытка %s/%s, пропускаю без паузы",
                        session_name, friend, e, invalid_attempts, invalid_min_attempts,
                    )
                # "юзернейм не существует" — не сбой аккаунта, боту писать не о чем,
                # но в серию неудач подряд это всё равно засчитываем.
                if await note_failure(friend, e, notify=not is_username_not_found(reason)):
                    break
                continue
            except FloodWaitError as e:
                stats["errors"] += 1
                wait_time = max(wait_after_error, e.seconds)
                log.error("[%s] FloodWait для %s: нужно ждать %s сек", session_name, friend, e.seconds)
                await record_account_day(session_name, failed=1)
                if await note_failure(friend, e, notify=True):
                    break
                if e.seconds > max_flood_wait_in_cycle:
                    flood_wait_pause_seconds = e.seconds
                    stats["status"] = "flood_wait"
                    log.warning(
                        "[%s] FloodWait %s сек дольше %s — не жду внутри цикла, останавливаю "
                        "рассылку аккаунта и ставлю паузу на это время",
                        session_name, e.seconds, max_flood_wait_in_cycle,
                    )
                    break
                log.info("[%s] Жду %s секунд перед продолжением", session_name, wait_time)
                await asyncio.sleep(wait_time)
                continue
            except PeerFloodError as e:
                stats["status"] = "peer_flood"
                stats["errors"] += 1
                stats["peer_flood_events"] += 1
                stats["sent_this_run"] = total_sent
                # Сохраняем паузу до обращения к боту, даже если ранее были успешные отправки.
                until = await set_no_send_pause(session_name, cfg.get("no_send_pause_hours", 24), reason="peer_flood")
                log.critical(
                    "[%s] PeerFloodError – рассылка приостановлена до %s",
                    session_name, until.strftime("%d.%m %H:%M"),
                )
                await set_inflight(session_name, None)
                await record_account_day(session_name, failed=1)
                await notify_error_bot(client, cfg, session_name, friend, e)
                return stats
            except UsernameInvalidError as e:
                # USERNAME_INVALID из ResolveUsernameRequest — проблема получателя, а не
                # сбой аккаунта: не ошибка, без уведомления бота, не идёт в серию неудач
                # подряд и не считается попыткой (иначе цикл из одних таких получателей
                # отправил бы аккаунт на паузу no_send_pause_hours). В чёрный список
                # сразу, чтобы не пробовать его заново в каждом цикле.
                attempts -= 1
                await register_invalid(friend, str(e), confirmed=True)
                log.warning(
                    "[%s] Невалидный юзернейм %s (ResolveUsernameRequest): %s — в чёрный список",
                    session_name, friend, e,
                )
                await asyncio.sleep(username_invalid_pause)
                continue
            except Exception as e:
                stats["errors"] += 1
                if is_permanently_unwritable(e):
                    await register_invalid(friend, str(e), confirmed=True)
                    log.error(
                        "[%s] %s недоступен для отправки: %s — сразу в чёрный список, больше не пробую",
                        session_name, friend, e,
                    )
                    if await note_failure(friend, e, notify=False):
                        break
                    continue
                log.error("[%s] Ошибка отправки для %s: %s", session_name, friend, e)
                # Обрыв сети или умерший прокси — не вина аккаунта, в итог не пишем.
                if not isinstance(e, (OSError, asyncio.TimeoutError)):
                    await record_account_day(session_name, failed=1)
                if await note_failure(friend, e, notify=True):
                    break
                log.info("[%s] Жду %s секунд перед продолжением", session_name, wait_after_error)
                await asyncio.sleep(wait_after_error)
                continue

            await mark_friend_sent(friend, session_name)
            await record_account_day(session_name, sent=1)

            if window_limit is not None:
                total_in_window = await register_sent(session_name, window_hours)
                log.info(
                    "[%s] Отправлено %s/%s за это окно (за последние %sч всего %s/%s) -> %s",
                    session_name, sent, limit, window_hours, total_in_window, window_limit, friend,
                )
                if total_in_window >= window_limit:
                    wait_seconds = seconds_until_window_reset(session_name, window_hours)
                    log.info(
                        "[%s] Достигнут лимит за %sч (%s/%s) — рассылку для этого аккаунта на этом "
                        "цикле завершаю (~%s сек до сброса окна); аккаунт остаётся на связи для "
                        "автоответа, отправка возобновится сама на одном из следующих циклов.",
                        session_name, window_hours, total_in_window, window_limit, int(wait_seconds),
                    )
                    stats["status"] = "window_limit"
                    break
            else:
                log.info("[%s] Отправлено %s/%s -> %s", session_name, sent, limit, friend)

            await asyncio.sleep(random.uniform(delay_min, delay_max))

        # Цикл аккаунта дошёл до конца штатно (break/исчерпан список) — отметка
        # inflight больше не нужна: успешная отправка уже записана в
        # sent_friends.json, а неудачная должна повториться как обычно. Если процесс
        # убит раньше, сюда не дойдём, и отметку разберёт recover_inflight.
        await set_inflight(session_name, None)

        stats["sent_this_run"] = total_sent
        if paused_by_bot:
            # Пауза уже стоит (12 ч от ответа бота) — не перезаписываем её
            # стандартной no_send_pause_hours ниже.
            log.info("[%s] Готово. Всего отправлено за запуск: %s", session_name, total_sent)
            return stats
        if flood_wait_pause_seconds is not None:
            # Длинный FloodWait: пауза ровно на срок, который назвал Telegram,
            # а не стандартные no_send_pause_hours.
            until = await set_no_send_pause(session_name, flood_wait_pause_seconds / 3600, reason="flood_wait")
            log.warning(
                "[%s] FloodWait %s сек — пауза рассылки до %s",
                session_name, flood_wait_pause_seconds, until.strftime("%d.%m %H:%M"),
            )
            log.info("[%s] Готово. Всего отправлено за запуск: %s", session_name, total_sent)
            return stats
        # Пытался отправлять, но не вышло ни одного сообщения — аккаунт уходит
        # на паузу (no_send_pause_hours, по умолчанию сутки): рассылку не
        # начинает, но остаётся на связи, автоответ работает.
        too_many_errors = stats["status"] == "too_many_consecutive_errors"
        if (attempts > 0 and total_sent == 0) or too_many_errors:
            if too_many_errors:
                reason = f"{max_consecutive_failures} ошибок подряд"
            else:
                reason = "За цикл не удалось отправить ни одного сообщения"
            pause_hours = cfg.get("no_send_pause_hours", 24)
            until = await set_no_send_pause(session_name, pause_hours)
            log.warning(
                "[%s] %s (попыток: %s) — пауза рассылки на %sч, до %s",
                session_name, reason,
                attempts, pause_hours, until.strftime("%d.%m %H:%M"),
            )
        log.info("[%s] Готово. Всего отправлено за запуск: %s", session_name, total_sent)
        return stats
    finally:
        # Клиента НЕ отключаем — он живёт весь процесс и между циклами рассылки
        # продолжает принимать входящие сообщения для автоответа. Если рассылка
        # где-то оставила его отключённым (например, после паузы по лимиту) —
        # поднимаем соединение обратно сразу, не дожидаясь следующего цикла.
        if stats["status"] != "frozen" and not stats.get("delete_session") and not client.is_connected():
            try:
                await asyncio.wait_for(client.connect(), timeout=cfg.get("connect_timeout_seconds", 30))
                log.info("[%s] Переподключён после рассылки", session_name)
            except Exception as e:
                log.warning(
                    "[%s] Не переподключился после рассылки (%s) — вернётся в начале следующего цикла",
                    session_name, e,
                )


REPORT_INVITE_RE = re.compile(r"(?:joinchat/|\+)([\w-]+)")


def _load_report_state() -> dict:
    if not REPORT_STATE_PATH.exists():
        return {}
    try:
        return json.loads(REPORT_STATE_PATH.read_text(encoding="utf-8"))
    except json.JSONDecodeError:
        return {}


def mark_report_sent_today() -> None:
    REPORT_STATE_PATH.write_text(
        json.dumps({"last_sent_date": datetime.now().date().isoformat()}, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )


def report_due(cfg: dict) -> bool:
    if not cfg.get("report_chat_invite"):
        return False
    if _load_report_state().get("last_sent_date") == datetime.now().date().isoformat():
        return False
    hour_str, minute_str = cfg.get("report_time", "21:00").split(":")
    target = datetime.now().replace(hour=int(hour_str), minute=int(minute_str), second=0, microsecond=0)
    return datetime.now() >= target


def count_sent_today() -> tuple:
    data = load_json_map(SENT_PATH)
    today = datetime.now().date()
    total_today = total = 0
    for entry in data.values():
        if not isinstance(entry, dict) or entry.get("delivery_unknown"):
            continue
        total += 1
        if datetime.fromisoformat(entry["sent_at"]).date() == today:
            total_today += 1
    return total_today, total


async def resolve_report_chat(client: TelegramClient, invite_link: str):
    match = REPORT_INVITE_RE.search(invite_link)
    if not match:
        raise ValueError(f"Не удалось распознать инвайт-ссылку: {invite_link}")
    invite_hash = match.group(1)
    try:
        result = await client(ImportChatInviteRequest(invite_hash))
        # В текущем слое API ImportChatInviteRequest возвращает не голый Updates,
        # а обёртку ChatInviteJoinResultOk с настоящим Updates внутри .updates.
        updates = getattr(result, "updates", result)
        return updates.chats[0]
    except UserAlreadyParticipantError:
        invite_info = await client(CheckChatInviteRequest(invite_hash))
        return invite_info.chat


def _load_report_topics() -> dict:
    if not REPORT_TOPICS_PATH.exists():
        return {}
    try:
        return json.loads(REPORT_TOPICS_PATH.read_text(encoding="utf-8"))
    except json.JSONDecodeError:
        return {}


def _extract_new_topic_id(result) -> int:
    """Из Updates, которые вернул CreateForumTopicRequest, достаёт id только что
    созданной темы — это id её служебного сообщения о создании."""
    for upd in result.updates:
        msg = getattr(upd, "message", None)
        if msg is not None:
            return msg.id
    raise RuntimeError("API не вернул сообщение о создании темы")


async def ensure_report_topics(client: TelegramClient, cfg: dict, session_name: str, chat) -> dict | None:
    """Гарантирует, что в группе отчётов есть темы «Входящие» и «Отчёты», и
    возвращает их id: {"incoming": id, "reports": id}.

    Id кэшируются в report_topics.json и привязаны к конкретной ссылке
    report_chat_invite — если ссылка в конфиге сменится на другую группу, темы
    будут созданы заново уже в ней. Включение форум-режима и создание темы
    требуют у аккаунта, который сейчас пытается это сделать, прав админа
    «Manage topics» в этой группе — если прав нет, возвращает None, и дальше
    всё уходит как раньше, без разбивки по темам (в общий поток).

    report_topics_enabled: false в конфиге — не трогать группу вообще (не
    включать форум, не создавать темы), всё уходит в общий поток.
    """
    invite_link = cfg.get("report_chat_invite")
    if not invite_link or not cfg.get("report_topics_enabled", True):
        return None

    async with _topics_lock:
        state = _load_report_topics()
        if (
            state.get("invite_link") == invite_link
            and state.get("incoming_topic_id")
            and state.get("reports_topic_id")
        ):
            return {"incoming": state["incoming_topic_id"], "reports": state["reports_topic_id"]}

        try:
            if not getattr(chat, "forum", False):
                await client(ToggleForumRequest(channel=chat, enabled=True, tabs=False))

            # Темы мог создать другой аккаунт раньше (в этом же процессе или в
            # прошлом запуске, если файл состояния потёрли) — ищем по названию,
            # чтобы не плодить дубликаты.
            existing = await client(GetForumTopicsRequest(
                peer=chat, offset_date=None, offset_id=0, offset_topic=0, limit=100,
            ))
            incoming_id = None
            reports_id = None
            for topic in existing.topics:
                title = getattr(topic, "title", None)
                if title == "Входящие":
                    incoming_id = topic.id
                elif title == "Отчёты":
                    reports_id = topic.id

            if incoming_id is None:
                res = await client(CreateForumTopicRequest(
                    peer=chat, title="Входящие", random_id=helpers.generate_random_long(),
                ))
                incoming_id = _extract_new_topic_id(res)
            if reports_id is None:
                res = await client(CreateForumTopicRequest(
                    peer=chat, title="Отчёты", random_id=helpers.generate_random_long(),
                ))
                reports_id = _extract_new_topic_id(res)

            new_state = {
                "invite_link": invite_link,
                "incoming_topic_id": incoming_id,
                "reports_topic_id": reports_id,
            }
            REPORT_TOPICS_PATH.write_text(
                json.dumps(new_state, ensure_ascii=False, indent=2), encoding="utf-8"
            )
            log.info(
                "[%s] Темы в группе отчётов готовы: Входящие=%s, Отчёты=%s",
                session_name, incoming_id, reports_id,
            )
            return {"incoming": incoming_id, "reports": reports_id}
        except Exception as e:
            log.error(
                "[%s] Не удалось создать/найти темы в группе отчётов (нужны права "
                "админа «Manage topics»?) — отправляю без разбивки по темам: %s",
                session_name, e,
            )
            return None


async def send_to_chat(client: TelegramClient, chat, text: str, topic_id: int | None = None) -> int | None:
    """Отправляет text в chat; если topic_id задан — именно в эту тему форума.

    client.send_message() у Telethon не умеет адресовать темы (не выставляет
    top_msg_id), поэтому для тем собираем запрос вручную: реплай на служебное
    сообщение темы (topic_id) и top_msg_id = тот же id — так Telegram кладёт
    сообщение в саму тему, а не в общий поток.
    """
    if topic_id is None:
        msg = await client.send_message(chat, text)
        return msg.id
    peer = await client.get_input_entity(chat)
    result = await client(SendMessageRequest(
        peer=peer,
        message=text,
        random_id=helpers.generate_random_long(),
        reply_to=InputReplyToMessage(reply_to_msg_id=topic_id, top_msg_id=topic_id),
    ))
    # Id отправленного сообщения — для ответов реплаем (см. remember_reply_target).
    for upd in getattr(result, "updates", []):
        if isinstance(upd, UpdateMessageID):
            return upd.id
    for upd in getattr(result, "updates", []):
        msg = getattr(upd, "message", None)
        if getattr(msg, "id", None):
            return msg.id
    return None


async def notify_report_group(client: TelegramClient, cfg: dict, session_name: str, sender, text: str) -> None:
    """Пересылает в группу отчётов (report_chat_invite), в тему «Входящие»,
    каждое входящее от человека: с какого аккаунта, от кого и что написали. Не
    зависит от autoreply_enabled — это отдельное уведомление для команды, а не
    автоответ самому человеку.
    """
    invite_link = cfg.get("report_chat_invite")
    if not invite_link:
        return
    try:
        chat = _report_chat_cache.get(session_name)
        if chat is None:
            chat = await resolve_report_chat(client, invite_link)
            _report_chat_cache[session_name] = chat
        topics = await ensure_report_topics(client, cfg, session_name, chat)
        topic_id = topics["incoming"] if topics else None
        username = getattr(sender, "username", None)
        who = f"@{username}" if username else f"id{sender.id}"
        account = Path(session_name).name
        body = text.strip() if text else "[сообщение без текста]"
        msg_id = await send_to_chat(client, chat, f"✉️ {account} ← {who}\n\n{body}", topic_id)
        if msg_id:
            await remember_reply_target(utils.get_peer_id(chat), msg_id, session_name, sender)
    except Exception as e:
        log.error("[%s] Не удалось переслать входящее в группу отчётов: %s", session_name, e)


async def remember_reply_target(chat_id: int, msg_id: int, session_name: str, sender) -> None:
    """Запоминает, к кому относится уведомление о входящем в группе отчётов."""
    async with _reply_map_lock:
        try:
            data = load_json_map(REPLY_MAP_PATH)
        except RuntimeError:
            data = {}
        # Старше 30 дней — выкидываем, чтобы файл не рос бесконечно.
        cutoff = (datetime.now() - timedelta(days=30)).isoformat(timespec="seconds")
        data = {k: v for k, v in data.items() if v.get("at", "") >= cutoff}
        data[f"{chat_id}:{msg_id}"] = {
            "session": Path(session_name).name,
            "user_id": sender.id,
            "username": getattr(sender, "username", None),
            "at": datetime.now().isoformat(timespec="seconds"),
        }
        save_json_map(REPLY_MAP_PATH, data)


def make_group_reply_handler(session_name: str):
    """Ответ человеку прямо из группы отчётов от лица аккаунта.

    Кто-то из команды отвечает реплаем на уведомление «✉️ аккаунт ← человек»
    в группе — и аккаунт, которому этот человек писал, пересылает ему этот
    ответ в личку (текст, фото, файлы, голосовые — как есть). В группу ничего
    не пишет: если отправилось — ставит реакцию group_reply_reaction (👍) на
    реплай, если нет — без реакции, причина в логе. Остальные аккаунты на тот же реплай
    не реагируют: в reply_map.json записано, чьё это уведомление.

    group_reply_enabled: false — выключить. group_reply_usernames — если задан,
    отвечать могут только эти люди; иначе любой человек в группе отчётов.
    """
    async def handler(event) -> None:
        try:
            if event.is_private or not event.is_reply:
                return
            try:
                cfg = load_config()
            except Exception:
                return
            if cfg.get("mode", "message") != "message":
                return
            if not cfg.get("group_reply_enabled", True) or not cfg.get("report_chat_invite"):
                return
            reply_to = event.reply_to_msg_id
            target = load_json_map(REPLY_MAP_PATH).get(f"{event.chat_id}:{reply_to}")
            if not target or target.get("session") != Path(session_name).name:
                return

            sender = await event.get_sender()
            if sender is None or getattr(sender, "bot", False):
                return
            allowed = cfg.get("group_reply_usernames")
            username = getattr(sender, "username", None)
            if allowed:
                if not username or normalize_username(username) not in {normalize_username(u) for u in allowed}:
                    return

            key = ("reply", event.chat_id, event.id)
            if key in _handled_commands:
                return
            _handled_commands.add(key)

            who = f"@{target['username']}" if target.get("username") else f"id{target['user_id']}"
            try:
                try:
                    peer = await event.client.get_input_entity(target["user_id"])
                except ValueError:
                    # Нет в кэше сессии — пробуем по юзернейму.
                    if not target.get("username"):
                        raise
                    peer = await event.client.get_input_entity(target["username"])
                await event.client.send_message(peer, event.message)
            except Exception as e:
                log.error("[%s] Не удалось отправить ответ из группы %s: %s", session_name, who, e)
                return
            log.info("[%s] Ответ из группы отправлен %s (от %s)", session_name, who,
                     f"@{username}" if username else getattr(sender, "id", "?"))
            # Отметка «доставлено» — реакция на реплай в группе, без лишних сообщений.
            try:
                await event.client(SendReactionRequest(
                    peer=await event.get_input_chat(),
                    msg_id=event.id,
                    reaction=[ReactionEmoji(emoticon=cfg.get("group_reply_reaction", "👍"))],
                ))
            except Exception as e:
                log.warning("[%s] Не удалось поставить реакцию на ответ в группе: %s", session_name, e)
        except Exception as e:
            log.error("[%s] Ошибка ответа из группы: %s", session_name, e)

    return handler


DAYS_COMMAND_RE = re.compile(r"^/days(?:@\w+)?(?:\s+([+-]?\d+))?\s*$", re.IGNORECASE)


def make_admin_command_handler(session_name: str):
    """Строит обработчик команды /days в группе отчётов для одного аккаунта.

      /days       — показать текущее значение счётчика «дней с >N сообщений»;
      /days 15    — выставить ровно 15;
      /days +2    — прибавить (или -2 — отнять).

    Выполняется только от admin_usernames (по умолчанию @alegator228) и только в
    группе report_chat_invite; от остальных команда молча игнорируется.
    """
    async def handler(event) -> None:
        try:
            match = DAYS_COMMAND_RE.match(event.raw_text or "")
            if not match or event.is_private:
                return
            try:
                cfg = load_config()
            except Exception:
                return
            invite_link = cfg.get("report_chat_invite")
            if not invite_link:
                return

            sender = await event.get_sender()
            admins = {normalize_username(u) for u in cfg.get("admin_usernames", DEFAULT_ADMIN_USERNAMES)}
            username = getattr(sender, "username", None)
            if not username or normalize_username(username) not in admins:
                return

            chat = _report_chat_cache.get(session_name)
            if chat is None:
                chat = await resolve_report_chat(event.client, invite_link)
                _report_chat_cache[session_name] = chat
            if utils.get_peer_id(chat) != event.chat_id:
                return

            key = (event.chat_id, event.id)
            if key in _handled_commands:
                return
            _handled_commands.add(key)

            min_per_day = int(cfg.get("active_day_min_messages", 5))
            real = count_real_active_days(min_per_day)
            current = max(0, real + load_active_days_offset())
            arg = match.group(1)
            if arg is None:
                await event.reply(f"📅 Дней, когда отправлено больше {min_per_day} сообщений: {current}")
                return

            new = current + int(arg) if arg[0] in "+-" else int(arg)
            new = max(0, new)
            save_json_map(ACTIVE_DAYS_ADJUST_PATH, {
                "offset": new - real,
                "updated_at": datetime.now().isoformat(timespec="seconds"),
                "updated_by": normalize_username(username),
            })
            log.info("[%s] Счётчик дней изменён командой %s: %s -> %s (по факту %s)",
                     session_name, normalize_username(username), current, new, real)
            await event.reply(f"✅ Счётчик дней обновлён: {current} → {new}")
        except Exception as e:
            log.error("[%s] Ошибка команды /days: %s", session_name, e)

    return handler


async def _try_send_report(client: TelegramClient, session_name: str, invite_link: str, cfg: dict) -> bool:
    try:
        await ensure_connected(client, session_name)
        chat = await resolve_report_chat(client, invite_link)
        topics = await ensure_report_topics(client, cfg, session_name, chat)
        topic_id = topics["reports"] if topics else None
        if cfg.get("mode") == "invite":
            counts = invitations.today_counts(load_json_map(INVITATIONS_PATH))
            text = (
                f"📊 Приглашения за {datetime.now().strftime('%d.%m.%Y')}\n"
                f"Добавлено в группы: {counts['invited']}\n"
                f"Уже состояли: {counts['already_member']}\n"
                f"Результат неизвестен: {counts['unknown']}\n"
                f"Прочие пропуски: {counts.total() - counts['invited'] - counts['already_member'] - counts['unknown']}"
            )
            await send_to_chat(client, chat, text, topic_id)
            return True
        today_count, all_time_count = count_sent_today()
        min_per_day = int(cfg.get("active_day_min_messages", 5))
        active_days = count_active_days(min_per_day)
        text = (
            f"📊 Отчёт за {datetime.now().strftime('%d.%m.%Y')}\n"
            f"Разослано сегодня: {today_count}\n"
            f"Дней, когда отправлено больше {min_per_day} сообщений: {active_days}\n"
        )
        await send_to_chat(client, chat, text, topic_id)
        log.info("[%s] Дневной отчёт отправлен: сегодня %s, всего %s, дней >%s: %s",
                 session_name, today_count, all_time_count, min_per_day, active_days)
        return True
    except Exception as e:
        log.error("[%s] Не удалось отправить дневной отчёт: %s", session_name, e)
        return False


async def send_daily_report(cfg: dict, working: list) -> None:
    """Отправляет дневной отчёт в группу через любой из подключённых аккаунтов.

    Раньше здесь был запасной путь с временными подключениями к остальным
    сессиям. При постоянно живом пуле он опасен: второе соединение на ту же
    сессию роняет её ключ авторизации (AuthKeyDuplicatedError). Поэтому отчёт
    уходит только через аккаунты из пула; если ни один не смог — попробуем в
    следующем цикле.
    """
    invite_link = cfg["report_chat_invite"]
    for r in working:
        if await _try_send_report(r["client"], r["session_name"], invite_link, cfg):
            mark_report_sent_today()
            await resolve_alert("report_failed")
            return
    log.error("Не удалось отправить дневной отчёт ни с одного из %s аккаунтов на связи", len(working))
    await alert(
        f"📊 <b>Дневной отчёт не отправлен</b> в группу ни с одного из {len(working)} аккаунтов на связи — "
        "попробую в следующем цикле. Подробности — в logs/broadcast.log.",
        key="report_failed", cooldown_hours=12,
    )


_last_proxy_expiry_check: datetime | None = None


async def check_proxy_expiry(cfg: dict, working: list) -> None:
    """Предупреждает в группу отчётов (тема «Отчёты»), что прокси скоро закончится.

    Проверяются только прокси, через которые сейчас реально на связи аккаунты
    этого клиента. Срок берётся из Proxyline API (proxyline_api_key в конфиге;
    пустой — проверка выключена), не чаще раза в proxy_expiry_check_interval_seconds.
    Предупреждение — за proxy_expiry_warn_hours до окончания, по каждому сроку
    один раз (proxy_expiry_notified.json); после продления date_end меняется — и
    за сутки до нового окончания предупредим снова.

    Если настроен бот управления (control_bot.json с token), сроки проверяет он
    (control_bot.py) — сразу по всем клиентам и с кнопкой продления, а здесь
    проверка выключается, чтобы не дублировать предупреждения в группу.
    """
    global _last_proxy_expiry_check
    if bot_alerts.bot_token():
        return
    api_key = cfg.get("proxyline_api_key")
    invite_link = cfg.get("report_chat_invite")
    if not api_key or not invite_link:
        return
    now = datetime.now()
    interval = cfg.get("proxy_expiry_check_interval_seconds", 3600)
    if _last_proxy_expiry_check and (now - _last_proxy_expiry_check).total_seconds() < interval:
        return

    used = {}
    for r in working:
        proxy = r.get("proxy")
        if proxy and proxy["type"] != "mtproto":
            used.setdefault(proxy_key(proxy), proxy)
    if not used:
        return

    try:
        entries = await asyncio.to_thread(fetch_proxyline_proxies, api_key)
    except Exception as e:
        log.error("Не удалось получить список прокси из Proxyline: %s", e)
        return
    _last_proxy_expiry_check = now

    notified = load_json_map(PROXY_EXPIRY_NOTIFIED_PATH)
    warn_before = timedelta(hours=cfg.get("proxy_expiry_warn_hours", 24))
    for key, proxy in sorted(used.items()):
        entry = find_proxyline_entry(proxy, entries)
        if entry is None:
            log.warning("Прокси %s не найден в Proxyline — срок окончания не проверить", key)
            continue
        date_end_raw = str(entry.get("date_end") or "")
        date_end = parse_proxyline_date(date_end_raw)
        if date_end is None:
            log.warning("Прокси %s: не удалось разобрать date_end=%r из Proxyline", key, date_end_raw)
            continue
        if notified.get(key) == date_end_raw or date_end - now > warn_before:
            continue

        status = "уже закончился" if date_end <= now else "заканчивается меньше чем через сутки"
        text = (
            f"⏰ Прокси {status}\n"
            f"🌐 {key}\n"
            f"📅 Окончание: {date_end.strftime('%d.%m.%Y %H:%M')}"
        )
        for r in working:
            try:
                await ensure_connected(r["client"], r["session_name"])
                chat = await resolve_report_chat(r["client"], invite_link)
                topics = await ensure_report_topics(r["client"], cfg, r["session_name"], chat)
                await send_to_chat(r["client"], chat, text, topics["reports"] if topics else None)
            except Exception as e:
                log.error("[%s] Не удалось отправить предупреждение об окончании прокси: %s", r["session_name"], e)
                continue
            log.info("Предупреждение об окончании прокси %s отправлено в группу отчётов", key)
            notified[key] = date_end_raw
            save_json_map(PROXY_EXPIRY_NOTIFIED_PATH, notified)
            break


async def presence_loop(session_name: str, client: TelegramClient) -> None:
    """Фоновая имитация «онлайн/офлайн» — независимо от рассылки и автоответа.

    Без этого аккаунт виден в сети только в момент отправки сообщений: зашёл,
    отправил пачку, пропал — характерный паттерн бота. Здесь аккаунт случайными
    интервалами переключается online/offline весь процесс, пока клиент на связи,
    как человек, время от времени открывающий телефон. Конфиг перечитывается на
    каждом витке — presence_simulation_enabled можно выключить на ходу.
    """
    while True:
        try:
            cfg = load_config()
        except Exception:
            await asyncio.sleep(60)
            continue

        if not cfg.get("presence_simulation_enabled", True) or not client.is_connected():
            await asyncio.sleep(60)
            continue

        try:
            await client(UpdateStatusRequest(offline=False))
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.debug("[%s] presence: не удалось отметиться online (%s)", session_name, e)

        try:
            lo, hi = cfg.get("presence_online_seconds", [60, 600])
            await asyncio.sleep(random.uniform(lo, hi))

            await client(UpdateStatusRequest(offline=True))
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.debug("[%s] presence: не удалось отметиться offline (%s)", session_name, e)

        lo, hi = cfg.get("presence_offline_seconds", [300, 1800])
        await asyncio.sleep(random.uniform(lo, hi))


async def _drop_from_pool(
    pool: dict, session_name: str, *, delete_session: bool = False,
    move_to: Path | None = None, recycle: bool = False,
) -> bool:
    delete_session = delete_session or recycle
    entry = pool.pop(session_name, None)
    if entry is None:
        if not delete_session:
            return False
        try:
            with session_lock(Path(f"{session_name}.session")):
                return await delete_dead_session(session_name, recycle=recycle)
        except SessionLockError as exc:
            log.warning("[%s] Не удалось очистить сессию: %s", session_name, exc)
            return False

    with entry["session_lock"]:
        task = entry.get("presence_task")
        if task:
            task.cancel()
            # Дожидаемся фактической отмены (не просто ставим флаг) — иначе задача
            # может в этот самый момент дёргать API того же клиента, который мы
            # сейчас отключаем, плюс asyncio ругается на "Task was destroyed but it
            # is pending", если отменённую задачу не забрать.
            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass
        try:
            await disconnect_client(entry["client"])
        except Exception as exc:
            log.warning("[%s] Не удалось отключить клиент: %s", session_name, exc)
            return False
        if move_to is not None:
            return await move_session_aside(session_name, move_to)
        return delete_session and await delete_dead_session(session_name, recycle=recycle)


async def delete_idle_sessions(cfg: dict, pool: dict) -> None:
    """Отправляет в корзину сессии аккаунтов, которые idle_session_days дней подряд (по
    умолчанию 1) ничего не разослали, и освобождает их места на прокси — туда
    сядут аккаунты, которым не хватило.

    Удаляем только тех, у кого в каждый из этих завершённых дней были сбои самого
    аккаунта (PeerFlood, FloodWait, заморозка…) и не было ни одной отправки. Не
    трогаем:
      - аккаунты, у которых в какой-то из дней не было попыток отправки: карантин,
        тихие часы, пауза, лимит окна, пустой friends.txt, выключенный компьютер —
        «ничего не разослал» не по их вине;
      - аккаунты, у которых ошибки были только из-за получателей (удалён,
        закрыл ЛС, неверный юзернейм) или сети/прокси;
      - аккаунты, которые сегодня уже успели отправить (оправились).
    Проверка идёт в начале каждого цикла, так что сработает в первом же цикле
    после полуночи. Отключается ключом delete_idle_sessions: false в config.json;
    число дней — ключ idle_session_days.
    """
    if not cfg.get("delete_idle_sessions", True):
        return
    try:
        need_days = int(cfg.get("idle_session_days", DEFAULT_IDLE_SESSION_DAYS))
    except (TypeError, ValueError):
        need_days = DEFAULT_IDLE_SESSION_DAYS
    need_days = min(max(need_days, 1), ACCOUNT_DAILY_KEEP_DAYS)

    today = datetime.now().date()
    today_key = today.isoformat()
    idle_keys = [(today - timedelta(days=i)).isoformat() for i in range(1, need_days + 1)]
    async with _account_daily_lock:
        data = _load_account_daily()

    deleted = []
    for session_name in discover_accounts():
        days = data.get(account_key(session_name), {})
        if days.get(today_key, {}).get("sent", 0) > 0:
            continue
        past = [days.get(k) for k in idle_keys]
        if not all(d and d.get("sent", 0) == 0 and d.get("failed", 0) > 0 for d in past):
            continue
        log.warning(
            "[%s] %s дн. подряд (%s — %s) не отправлено ни одного сообщения (сбоев аккаунта: %s) — "
            "отправляю сессию в корзину и освобождаю место на прокси",
            session_name, need_days, idle_keys[-1], idle_keys[0], sum(d["failed"] for d in past),
        )
        # Сначала отключаем клиента — открытый .session в Windows не удалить.
        if not await _drop_from_pool(pool, session_name, recycle=True):
            continue  # файл не удалился — вернёмся к нему в следующем цикле
        deleted.append(session_name)
        async with _account_daily_lock:
            data = _load_account_daily()
            if data.pop(account_key(session_name), None) is not None:
                save_json_map(ACCOUNT_DAILY_PATH, data)

    if deleted:
        await alert(
            f"🗑 <b>Сессии отправлены в корзину ({len(deleted)})</b>: {need_days} дн. подряд ни одной отправки, "
            "только сбои аккаунта (спамблок, заморозка…). Место на прокси освобождено.\n"
            + "\n".join(f"• <code>{esc(account_key(n))}</code>" for n in deleted)
        )


async def connected_account_status(entry: dict) -> str:
    client = entry["client"]
    if await is_frozen(client):
        return "frozen"
    me = await client.get_me()
    entry["me"] = me
    return "no_premium" if me is not None and not me.premium else "ok"


async def sync_pool(cfg: dict, pool: dict) -> list:
    """Держит пул постоянно подключённых аккаунтов в актуальном состоянии.

    Раньше каждый цикл заново подключал и отключал все аккаунты. Теперь аккаунт
    подключается один раз и живёт весь процесс — только так между циклами
    рассылки работает автоответ (Telethon принимает входящие, пока клиент на
    связи). За вызов эта функция:

      1. проверяет авторизацию, заморозку и Premium у подключённых клиентов;
      2. подключает новые .session и тех, кого только что уронило.

    Сессии, у которых Telegram подтвердил потерю авторизации (в том числе
    AuthKeyDuplicatedError), удаляются с диска — и живые из пула, и новые. Новые
    остаются на диске при ошибке проверки поиска пользователя (см. connect_account).
    Замороженные аккаунты отключаются, а сбой записывается для дневной проверки
    в delete_idle_sessions. Сессии без Telegram Premium переносятся в NO_PREMIUM_DIR,
    освобождая место на прокси.

    Прокси закрепляется за сессией при первом подключении; правку proxies.txt по
    уже живой сессии подхватит только перезапуск. Сессий на один прокси — не больше
    max_accounts_per_proxy; кому прокси не хватило, в этом цикле вообще не
    подключаются (см. assign_proxies).

    Возвращает список статистик по аккаунтам, которых в этом цикле нет на связи —
    чтобы они попали в отчёт.
    """
    skipped: list = []
    # Для уведомления в бота управления (alert_pool_events).
    removed: list = []      # (сессия, причина) — удалены как мёртвые
    moved: list = []        # отложены без Premium
    skip_connect: set[str] = set()
    failed: list = []       # (сессия, прокси, статус, ошибка) — не подключились, ещё попробуем
    no_proxy: list = []     # не хватило места на прокси
    timeout = cfg.get("connect_timeout_seconds", 30)
    # До discover_accounts(), чтобы удалённые и отложенные сессии не попали в шаг 2.
    for session_name, entry in list(pool.items()):
        client = entry["client"]
        try:
            entry.pop("me", None)  # Для диалогов используем только текущую проверку аккаунта.
            if not client.is_connected():
                log.warning("[%s] Соединение потеряно, пробую вернуть клиента", session_name)
                await asyncio.wait_for(client.connect(), timeout=timeout)
                log.info("[%s] Клиент восстановлен", session_name)
            revoked = await asyncio.wait_for(auth_is_revoked(client, session_name), timeout=timeout)
            status = "auth_revoked" if revoked else await asyncio.wait_for(
                connected_account_status(entry), timeout=timeout,
            )
        except REVOKED_SESSION_ERRORS:
            status = "auth_revoked"
        except FrozenMethodInvalidError:
            status = "frozen"
        except Exception as e:
            log.warning("[%s] Не удалось проверить клиента (%r)", session_name, e)
            if not client.is_connected():
                # Пересоздам в этом цикле (шаг 2).
                await _drop_from_pool(pool, session_name)
            continue
        if status == "auth_revoked":
            log.critical("[%s] Клиент потерял авторизацию", session_name)
            if await _drop_from_pool(pool, session_name, delete_session=True):
                removed.append((session_name, "потерял авторизацию"))
        elif status in ("frozen", "no_premium"):
            skip_connect.add(session_name)
            if status == "frozen":
                detail = FROZEN_DETAIL
                await record_account_day(session_name, failed=1)
                await _drop_from_pool(pool, session_name)
                failed.append((session_name, entry["proxy"], status, detail))
            else:
                detail = "Account has no Telegram Premium"
                if await _drop_from_pool(pool, session_name, move_to=NO_PREMIUM_DIR):
                    moved.append(session_name)
                else:
                    detail += "; could not move session"
                    failed.append((session_name, entry["proxy"], status, detail))
            skipped.append(skipped_account_stats({
                "session_name": session_name,
                "proxy": entry["proxy"],
                "status": status,
                "error_detail": detail,
            }))

    accounts = discover_accounts()
    if not accounts:
        log.warning("Не найдено ни одного .session файла в %s", SESSIONS_DIR)
        await alert_pool_events(cfg, removed, moved, failed, no_proxy, 0, 0)
        return skipped
    log.info("Найдено аккаунтов: %s", len(accounts))

    default_proxy_type = cfg.get("default_proxy_type", "socks5")
    proxies = load_proxies(PROXIES_PATH, default_proxy_type)
    if proxies:
        log.info("Загружено прокси: %s", len(proxies))
    else:
        log.info("Список прокси пуст (%s)", PROXIES_PATH.name)
    max_per_proxy = cfg.get("max_accounts_per_proxy", 1)
    proxy_map = await assign_proxies(accounts, proxies, max_per_proxy, default_proxy_type)

    # 2. Подключаем новые сессии и те, что только что выпали из пула.
    #    Обработчик автоответа вешаем всегда — включён он или нет решается на
    #    каждое входящее по config.json (autoreply_enabled), так что автоответ
    #    можно включить/выключить без перезапуска.
    for session_name in accounts:
        if session_name in pool or session_name in skip_connect:
            continue
        proxy = proxy_map.get(session_name)
        if proxy is PROXY_CAPACITY_EXCEEDED:
            # Уже залогировано внутри assign_proxies одной сводной строкой.
            no_proxy.append(session_name)
            skipped.append({
                "session_name": session_name,
                "proxy": None,
                "status": "no_proxy_capacity",
                "sent_this_run": 0,
                "errors": 0,
                "peer_flood_events": 0,
            })
            continue
        with ExitStack() as locks:
            try:
                locks.enter_context(session_lock(Path(f"{session_name}.session")))
            except SessionLockError as exc:
                log.warning("[%s] %s", session_name, exc)
                result = {
                    "session_name": session_name,
                    "proxy": proxy,
                    "status": exc.status,
                    "error_detail": str(exc),
                }
                skipped.append(skipped_account_stats(result))
                if exc.status != "session_busy":
                    failed.append((session_name, proxy, exc.status, str(exc)))
                continue
            res = await connect_account(cfg, session_name, proxy)
            if res.get("status") != "ok":
                log.warning("[%s] Не подключён: %s (%s)", session_name, res["status"], res.get("error_detail", ""))
                if res.get("delete_session"):
                    if await delete_dead_session(session_name):
                        removed.append((session_name, f"{res['status']}: {res.get('error_detail', '')}"))
                elif res.get("move_session"):
                    if await move_session_aside(session_name, NO_PREMIUM_DIR):
                        moved.append(session_name)
                else:
                    if res["status"] == "frozen":
                        await record_account_day(session_name, failed=1)
                    failed.append((session_name, proxy, res["status"], res.get("error_detail", "")))
                skipped.append(skipped_account_stats(res))
                continue
            client = res["client"]
            try:
                client.add_event_handler(
                    make_autoreply_handler(session_name, pool),
                    events.NewMessage(incoming=True),
                )
                client.add_event_handler(
                    make_admin_command_handler(session_name),
                    events.NewMessage(incoming=True, pattern=DAYS_COMMAND_RE),
                )
                client.add_event_handler(
                    make_group_reply_handler(session_name),
                    events.NewMessage(incoming=True),
                )
                client.add_event_handler(
                    make_bot_reply_handler(session_name),
                    events.NewMessage(incoming=True),
                )
                presence_task = asyncio.create_task(presence_loop(session_name, client))
            except BaseException:
                await disconnect_client(client)
                raise
            pool[session_name] = {
                "session_name": session_name,
                "client": client,
                "proxy": res["proxy"],
                "me": res["me"],
                "presence_task": presence_task,
                "session_lock": locks.pop_all(),
            }
            log.info("[%s] На связи", session_name)

    log.info("Аккаунтов на связи: %s из %s", len(pool), len(accounts))
    await alert_pool_events(cfg, removed, moved, failed, no_proxy, len(accounts), len(proxies))
    return skipped


async def alert_pool_events(
    cfg: dict, removed: list, moved: list, failed: list, no_proxy: list, n_accounts: int, n_proxies: int,
) -> None:
    """Сводка sync_pool в бота управления: удалённые/отложенные сессии — по
    факту, а повторяющиеся каждый цикл проблемы (не подключаются, не хватает
    прокси) — не чаще раза в несколько часов, пока список тот же."""
    if removed:
        await alert(
            f"🗑 <b>Удалены нерабочие сессии ({len(removed)})</b>\n"
            + "\n".join(f"• <code>{esc(account_key(n))}</code> — {esc(reason[:150])}" for n, reason in removed)
        )
    if moved:
        await alert(
            f"📦 <b>Без Telegram Premium — отложены в {NO_PREMIUM_DIR.name}</b> ({len(moved)})\n"
            + "\n".join(f"• <code>{esc(account_key(n))}</code>" for n in moved)
        )
    if failed:
        lines = [f"⚠️ <b>Не подключаются аккаунты ({len(failed)})</b> — пробую каждый цикл"]
        for name, proxy, status, detail in failed:
            via = f" через <code>{esc(proxy_key(proxy))}</code>" if proxy else ""
            lines.append(f"• <code>{esc(account_key(name))}</code>{via} — {esc(status)}: {esc(str(detail)[:120])}")
        if any(proxy for _, proxy, _, _ in failed):
            lines.append("Если все упираются в один прокси — скорее всего, он не работает или закончился "
                         "(🌐 Прокси в боте).")
        await alert("\n".join(lines), key="connect_failed", cooldown_hours=6,
                    fingerprint=sorted(account_key(n) for n, *_ in failed))
    else:
        await resolve_alert("connect_failed", "✅ Все аккаунты снова подключаются")
    if no_proxy:
        await alert(
            f"🌐 <b>Не хватает прокси</b>: {len(no_proxy)} из {n_accounts} аккаунтов не подключены "
            f"(лимит {cfg.get('max_accounts_per_proxy', 1)} акк. на прокси, в proxies.txt: {n_proxies}). "
            "Добавь прокси в proxies.txt клиента — подхватятся в следующем цикле.",
            key="no_proxy_capacity", cooldown_hours=12, fingerprint=len(no_proxy),
        )
    else:
        await resolve_alert("no_proxy_capacity", "✅ Прокси снова хватает всем аккаунтам")


async def run_account_activity(cfg: dict, pool: dict, skipped: list) -> dict | None:
    raw = cfg.get("account_activity")
    if not isinstance(raw, dict) or raw.get("enabled") is not True:
        return None

    stats = dict(messages=0, joined=0, requests=0, read=0, reactions=0, errors=0)
    try:
        settings = account_activity.Settings.parse(raw)
        state = load_json_map(ACTIVITY_PATH)
    except (ValueError, RuntimeError) as exc:
        log.error("Пропускаю действия аккаунтов: %s", exc)
        stats["errors"] += 1
        return stats

    accounts = {}
    for name, entry in pool.items():
        me = entry.get("me")
        if not me or not entry["client"].is_connected() or no_send_paused_until(name):
            continue
        day = await get_account_day_index(name)
        if day < cfg.get("quarantine_days", 2):
            continue
        if is_within_active_hours(account_hours(cfg, day), await get_device_profile(name)):
            accounts.setdefault(me.id, entry)

    try:
        turns = account_activity.plan_dialogs(state, accounts, settings.dialogs, datetime.now().date().isoformat())
    except (KeyError, ValueError, TypeError, AttributeError) as exc:
        log.error("Пропускаю диалоги: неверная запись в %s (%s)", ACTIVITY_PATH.name, exc)
        stats["errors"] += 1
        turns = {}
    visit = settings.channels and (settings.join or settings.read or settings.reactions)

    def save():
        save_json_map(ACTIVITY_PATH, state)

    async def perform(uid, entry):
        name, client = entry["session_name"], entry["client"]
        for action in ("dialog", "channel"):
            if no_send_paused_until(name):
                return
            try:
                async with asyncio.timeout(cfg.get("connect_timeout_seconds", 30)):
                    if action == "dialog" and uid in turns:
                        await account_activity.send_line(client, turns[uid], save)
                        stats["messages"] += 1
                    elif action == "channel" and visit:
                        progress = state.setdefault("channels", {}).setdefault(str(uid), {})
                        await account_activity.visit_channel(client, settings, progress, stats)
            except (FloodWaitError, PeerFloodError) as exc:
                stats["errors"] += 1
                if isinstance(exc, FloodWaitError):
                    reason, hours = "flood_wait", (exc.seconds + 1) / 3600
                else:
                    reason, hours = "peer_flood", cfg.get("no_send_pause_hours", 24)
                until = await set_no_send_pause(name, hours, reason=reason)
                log.warning("[%s] %s: %s, пауза до %s", name, action, reason, until)
                return
            except (FrozenMethodInvalidError, *REVOKED_SESSION_ERRORS) as exc:
                stats["errors"] += 1
                frozen = isinstance(exc, FrozenMethodInvalidError)
                if frozen:
                    await record_account_day(name, failed=1)
                skipped.append(skipped_account_stats({
                    **entry, "status": "frozen" if frozen else "auth_revoked", "error_detail": type(exc).__name__,
                }))
                await _drop_from_pool(pool, name, delete_session=not frozen)
                log.error("[%s] %s: %s, сессия отключена", name, action, type(exc).__name__)
                return
            except Exception as exc:
                stats["errors"] += 1
                log.warning("[%s] %s: %s", name, action, exc)

    async with asyncio.TaskGroup() as tasks:
        for uid, entry in accounts.items():
            tasks.create_task(perform(uid, entry))
    save()
    log.info("Действия аккаунтов: %s", stats)
    return stats


async def run_invite_cycle(cfg: dict, pool: dict, skipped: list, target) -> None:
    names = load_friends(INVITEES_PATH)
    history = load_json_map(INVITATIONS_PATH)
    queue = invitations.Queue(names, history, lambda data: save_json_map(INVITATIONS_PATH, data))
    limit = cfg.get("invite_limit_per_day", 5)
    delay = cfg.get("delay_between_messages_seconds", [15, 40])
    timeout = cfg.get("connect_timeout_seconds", 30)
    results = list(skipped)
    counts = Counter()

    async def perform(entry, stats):
        name, client = entry["session_name"], entry["client"]
        account = account_key(name)
        if not names:
            return
        if no_send_paused_until(name):
            stats["status"] = "no_send_pause"
            return
        day = await get_account_day_index(name)
        if day < cfg.get("quarantine_days", 2):
            stats["status"] = "quarantine"
            return
        device = await get_device_profile(name)
        hours = account_hours(cfg, day)
        if not is_within_active_hours(hours, device):
            stats["status"] = "quiet_hours"
            return
        remaining = limit - queue.used[account]
        if remaining <= 0:
            stats["status"] = "window_limit"
            return
        try:
            async with asyncio.timeout(timeout):
                await ensure_connected(client, name)
                group = await invitations.resolve_group(client, target)
            queue.select_group(group)
            for index in range(remaining):
                if not queue.pending:
                    break
                if index:
                    await asyncio.sleep(random.uniform(*delay))
                if not queue.pending or no_send_paused_until(name) or not is_within_active_hours(hours, device):
                    break
                recipient = queue.pending.popleft()
                async with asyncio.timeout(timeout):
                    outcome = await queue.process(client, group, recipient, account)
                counts[outcome] += 1
                if outcome == "invited":
                    stats["invited_this_run"] += 1
        except (FloodWaitError, PeerFloodError) as exc:
            if isinstance(exc, FloodWaitError):
                reason, duration = "flood_wait", (exc.seconds + 1) / 3600
            else:
                reason, duration = "peer_flood", cfg.get("no_send_pause_hours", 24)
                stats["peer_flood_events"] += 1
            until = await set_no_send_pause(name, duration, reason=reason)
            stats.update(status=reason, errors=1, paused_until=until.isoformat(timespec="seconds"))
            log.warning("[%s] Приглашения на паузе до %s (%s)", name, until, reason)
        except (FrozenMethodInvalidError, *REVOKED_SESSION_ERRORS) as exc:
            frozen = isinstance(exc, FrozenMethodInvalidError)
            stats.update(status="frozen" if frozen else "auth_revoked", errors=1)
            await _drop_from_pool(pool, name, delete_session=not frozen)
        except (RPCError, ValueError, TimeoutError, ConnectionError) as exc:
            stats.update(status="invite_error", errors=1, error_detail=type(exc).__name__)
            log.error("[%s] Приглашения остановлены (%s). Проверьте группу и права аккаунта.",
                      name, type(exc).__name__)

    if not names:
        log.warning("Список приглашений пуст или отсутствует (%s)", INVITEES_PATH.name)
    async with asyncio.TaskGroup() as tasks:
        for name in sorted(pool):
            entry = pool[name]
            stats = skipped_account_stats({**entry, "status": "ok"})
            stats["invited_this_run"] = 0
            results.append(stats)
            tasks.create_task(perform(entry, stats))

    # Без доступа к группе нельзя сопоставить список с её историей.
    remaining = None if names and history else len(names)
    if queue.prefix:
        remaining = sum(queue.prefix + name.lower() not in history for name in names)
    summary = {
        "total": len(names), "remaining": remaining, "invited": counts["invited"],
        "already_member": counts["already_member"],
        "skipped": counts.total() - counts["invited"] - counts["already_member"],
        "errors": sum(row["errors"] for row in results),
        "invited_today": invitations.today_counts(history)["invited"],
    }
    write_report(results, pool, invites=summary)


async def run_cycle(cfg: dict, pool: dict, skipped: list) -> None:
    """Один проход рассылки по уже подключённым аккаунтам из пула."""
    target = invitations.target(cfg)
    if target is not None:
        await run_invite_cycle(cfg, pool, skipped, target)
        return
    # До фильтра по sent_friends.json: прерванная отправка прошлого процесса
    # должна попасть в «уже отправлено» раньше, чем друзей разделят по аккаунтам.
    await recover_inflight()
    # Файлы лимитов проверяем до запуска аккаунтов: если и основной файл, и .bak
    # испорчены, load_json_map бросит RuntimeError и цикл прервётся целиком, а
    # не посреди asyncio.gather и не с обнулёнными окнами/паузами.
    _load_state()
    _load_warmup_state()
    _load_no_send_pause()
    activity = await run_account_activity(cfg, pool, skipped)
    if not pool:
        write_report(skipped, pool, activity)
        return
    friends = load_friends(FRIENDS_PATH)
    if not friends:
        log.warning("Список друзей пуст (%s), отправлять некому", FRIENDS_PATH.name)
        await alert(f"📭 <b>{FRIENDS_PATH.name} пуст</b> — рассылать некому.",
                    key="no_recipients", cooldown_hours=24, fingerprint="empty")
        write_report(skipped, pool, activity)
        return

    invalid_min_attempts = cfg.get("invalid_username_min_attempts", 1)
    # Один разбор sent_friends.json (у больших клиентов это десятки МБ) и для
    # фильтра, и для дней прогрева.
    sent_map = load_json_map(SENT_PATH)
    already_sent = {normalize_username(k) for k in sent_map}
    sending_days = sending_days_by_account(sent_map)
    del sent_map
    today_str = datetime.now().date().isoformat()
    already_invalid = load_invalid_friends(invalid_min_attempts)
    # friends хранит исходный регистр, а sent/invalid — нормализованные ключи.
    already_sent_here = [f for f in friends if normalize_username(f) in already_sent]
    invalid_skipped = [
        f for f in friends
        if normalize_username(f) in already_invalid and normalize_username(f) not in already_sent
    ]
    friends = [
        f for f in friends
        if normalize_username(f) not in already_sent and normalize_username(f) not in already_invalid
    ]
    if already_sent_here:
        log.info("Пропускаю %s друзей — им уже отправлено ранее (%s)", len(already_sent_here), SENT_PATH.name)
    if invalid_skipped:
        log.info(
            "Пропускаю %s друзей — юзернейм не резолвится %s+ раз подряд (%s)",
            len(invalid_skipped), invalid_min_attempts, INVALID_PATH.name,
        )
    if not friends:
        log.info("Все друзья из списка уже получили сообщение ранее или невалидны")
        await alert(
            f"📭 <b>База закончилась</b>: все из {FRIENDS_PATH.name} уже получили сообщение или невалидны "
            f"(отправлено: {len(already_sent_here)}, невалидных: {len(invalid_skipped)}). Залей новую базу.",
            key="no_recipients", cooldown_hours=24, fingerprint="exhausted",
        )
        write_report(skipped, pool, activity)
        return
    await resolve_alert("no_recipients", f"✅ В {FRIENDS_PATH.name} снова есть кому рассылать: {len(friends)}")
    log.info("Загружено друзей для рассылки: %s", len(friends))
    log.info("Рабочих аккаунтов: %s", len(pool))

    # Исключаем аккаунты на паузе до распределения получателей.
    active = []
    for name in sorted(pool):
        r = pool[name]
        until = no_send_paused_until(r["session_name"])
        if until is None:
            active.append(r)
            continue
        log.info(
            "[%s] Рассылка на паузе до %s (автоответ работает)",
            r["session_name"], until.strftime("%d.%m %H:%M"),
        )
        skipped = skipped + [{
            "session_name": r["session_name"],
            "proxy": _proxy_str(r["proxy"]),
            "status": "no_send_pause",
            "paused_until": until.isoformat(timespec="seconds"),
            "sent_this_run": 0,
            "errors": 0,
            "peer_flood_events": 0,
        }]
    if not active:
        log.warning("Все аккаунты в пуле на паузе, рассылка в этом цикле пропущена")
        await alert(
            f"⏸ <b>Все {len(pool)} аккаунтов на паузе</b> – рассылка возобновится после окончания паузы.",
            key="all_paused", cooldown_hours=12,
        )
        write_report(skipped, pool, activity)
        return
    await resolve_alert("all_paused", "▶️ Аккаунты вышли с паузы — рассылка идёт")

    async def run_active_account(entry: dict, chunk: list) -> dict:
        name = entry["session_name"]
        stats = await run_account(
            cfg, name, entry["client"], chunk, entry["proxy"],
            # Сегодняшний день не считаем: иначе после первой же отправки ступень
            # прогрева сдвигалась бы посреди дня, на следующем цикле.
            warmup_day_index=sum(1 for d in sending_days.get(account_key(name), ()) if d < today_str),
        )
        if stats["status"] == "frozen":
            await _drop_from_pool(pool, name)
        elif stats.get("delete_session") and await _drop_from_pool(pool, name, delete_session=True):
            await alert(
                f"🗑 <b>Удалена нерабочая сессия</b> <code>{esc(account_key(name))}</code>\n"
                f"Telegram подтвердил потерю авторизации ({esc(stats['error_detail'])}). Место на прокси освобождено."
            )
        return stats

    chunks = split_friends(friends, len(active))
    # Следующий цикл восстанавливает inflight, поэтому сначала ждём все аккаунты.
    results = await asyncio.gather(
        *(run_active_account(entry, chunk) for entry, chunk in zip(active, chunks)),
        return_exceptions=True,
    )
    for result in results:
        if isinstance(result, BaseException):
            raise result
    write_report(results + skipped, pool, activity)


def write_report(results: list, pool: dict, activity: dict | None = None, *, invites=None) -> None:
    # window_limit / quarantine / quiet_hours — аккаунт полностью жив (на связи,
    # автоответ работает), просто в этом цикле осознанно не слал: упёрся в
    # 12-часовой лимит, ещё не отбыл карантин, или сейчас его тихие часы.
    # В «рабочие» их всё равно считаем.
    accounts_working = sum(
        1 for r in results
        if r["status"] in ("ok", "peer_flood", "window_limit", "quarantine", "quiet_hours")
    )
    accounts_connected = sum(entry["client"].is_connected() for entry in pool.values())
    accounts_sending = sum(r["sent_this_run"] > 0 for r in results)
    restricted_accounts = {account_key(r["session_name"]) for r in results if r["status"] == "frozen"}
    if pool:
        pool_accounts = {account_key(name) for name in pool}
        restricted_accounts.update(
            account for account, pause in _active_send_pauses().items()
            if account in pool_accounts and isinstance(pause, dict)
            and pause.get("reason") in ("spambot_blocked", "flood_wait", "peer_flood")
        )
    total_sent_this_run = sum(r["sent_this_run"] for r in results)
    sent_recipients = {
        normalize_username(friend) for friend, entry in load_json_map(SENT_PATH).items()
        if isinstance(entry, dict) and not entry.get("delivery_unknown")
    }

    report = {
        "run_at": datetime.now().isoformat(timespec="seconds"),
        "accounts_total": len(pool.keys() | {r["session_name"] for r in results}),
        "accounts_working": accounts_working,
        "accounts_connected": accounts_connected,
        "accounts_sending": accounts_sending,
        "accounts_restricted": len(restricted_accounts),
        "recipients_sent_this_run": total_sent_this_run,
        "recipients_sent_all_time": len(sent_recipients),
        "accounts": results,
    }

    if invites is not None:
        report["accounts_inviting"] = sum(r.get("invited_this_run", 0) > 0 for r in results)
        report["mode"] = "invite"
        report["invitations"] = invites
    if activity is not None:
        report["account_activity"] = activity

    REPORTS_DIR.mkdir(exist_ok=True)
    report_path = REPORTS_DIR / f"report_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
    write_json(report_path, report)
    write_json(REPORTS_DIR / "latest.json", report)

    log.info("=== ОТЧЁТ ===")
    log.info("Аккаунтов работало: %s/%s", accounts_working, report["accounts_total"])
    if invites is not None:
        log.info("Приглашения за цикл: %s", invites)
    else:
        log.info("Разослано за этот запуск: %s", total_sent_this_run)
        log.info("Разослано всего за всё время: %s", report["recipients_sent_all_time"])
    for r in results:
        log.info(
            "  [%s] статус=%s %s=%s ошибок=%s",
            r["session_name"], r["status"], "добавлено" if invites is not None else "отправлено",
            r.get("invited_this_run", r["sent_this_run"]), r["errors"],
        )
    log.info("Отчёт сохранён: %s", report_path)


def _pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    if sys.platform == "win32":
        import ctypes

        PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
        STILL_ACTIVE = 259
        kernel32 = ctypes.windll.kernel32
        handle = kernel32.OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, False, pid)
        if not handle:
            return False
        try:
            code = ctypes.c_ulong()
            if kernel32.GetExitCodeProcess(handle, ctypes.byref(code)):
                return code.value == STILL_ACTIVE
            return True
        finally:
            kernel32.CloseHandle(handle)
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    return True


def acquire_lock() -> None:
    """Запрещает второй одновременный запуск broadcast.py.

    Теперь аккаунты держат соединение постоянно, поэтому второй процесс открыл бы
    те же .session с другого коннекта — и Telegram убил бы ключи авторизации
    всех аккаунтов (AuthKeyDuplicatedError), пришлось бы логиниться заново во
    все. Если в broadcast.lock записан живой PID — запуск прерывается.
    """
    if LOCK_PATH.exists():
        try:
            existing = int(LOCK_PATH.read_text(encoding="utf-8").strip())
        except (ValueError, OSError):
            existing = 0
        if existing and existing != os.getpid() and _pid_alive(existing):
            raise SystemExit(
                f"broadcast.py уже запущен (PID {existing}). Если это не так — "
                f"удалите файл {LOCK_PATH} и запустите снова."
            )
        if existing:
            log.warning("Устаревший %s (PID %s не найден) — перезаписываю", LOCK_PATH.name, existing)
    LOCK_PATH.write_text(str(os.getpid()), encoding="utf-8")


def release_lock() -> None:
    try:
        if LOCK_PATH.exists() and LOCK_PATH.read_text(encoding="utf-8").strip() == str(os.getpid()):
            LOCK_PATH.unlink()
    except OSError:
        pass


_SKIP_STATUS_TEXT = {
    "no_proxy_capacity": "не хватило прокси",
    "connect_timeout": "подключение зависло (прокси?)",
    "auth_failed": "не авторизованы / не подключились",
    "auth_key_duplicated": "ключ авторизации убит",
    "check_failed": "не прошли проверку",
    "frozen": "заморожены Telegram",
    "no_premium": "без Telegram Premium",
    "session_busy": "сессия занята другим процессом",
    "session_lock_error": "ошибка блокировки сессии",
}


def no_working_text(skipped: list) -> str:
    if not skipped:
        return (f"🚫 <b>Нет ни одного рабочего аккаунта</b> — рассылка стоит: в {SESSIONS_DIR.name}/ "
                "нет ни одной .session.")
    counts = Counter(r.get("status") for r in skipped)
    lines = [f"🚫 <b>Нет ни одного рабочего аккаунта</b> — рассылка стоит. Сессий: {len(skipped)}"]
    lines += [f"• {esc(_SKIP_STATUS_TEXT.get(st, st))}: {n}" for st, n in counts.most_common()]
    return "\n".join(lines)


async def maintain_backups(*, invite_mode: bool = False) -> bool:
    """Выполняется до подключения сессий и обработки получателей каждого клиента."""
    today = datetime.now().date().isoformat()
    problems = []
    repaired = []
    for name in state_backups.FILES:
        path = BASE_DIR / name
        try:
            try:
                state_backups.protect(path, today)
            except state_backups.BackupError:
                source = state_backups.repair(path)
                repaired.append(f"{name} ({source})")
                state_backups.protect(path, today)
        except (OSError, state_backups.BackupError) as exc:
            problems.append(name)
            log.error("Ошибка резервирования %s – %s", name, exc)
    if repaired:
        log.warning("Восстановлены файлы: %s", repaired)
        await alert("♻️ Восстановлены файлы – " + esc(", ".join(repaired)))
    if problems:
        await alert("⚠️ Проверьте /backups. Проблемные файлы – " + esc(", ".join(problems)),
                    key="backup_error", cooldown_hours=24, fingerprint=problems)
        optional = {"account_activity.json", "autoreplied.json"}
        if not invite_mode:
            optional.add(state_backups.INVITES)
        if set(problems) - optional:
            log.error("Рассылка приостановлена до восстановления (%s)", ", ".join(problems))
            return False
    else:
        await resolve_alert("backup_error", "✅ Резервные копии снова в порядке")
    return True


async def main() -> None:
    """Крутит рассылку вечным циклом, не разрывая соединения аккаунтов.

    Аккаунты подключаются один раз (sync_pool) и остаются на связи всё время
    работы процесса — за счёт этого между циклами рассылки продолжает работать
    автоответ на входящие. Каждая итерация: обновить пул подключений, разослать
    новых друзей из friends.txt (если есть) и, после report_time, отправить
    дневной отчёт.
    """
    pool: dict = {}
    try:
        while True:
            interval = 60
            try:
                cfg = load_config()
                invite_mode = invitations.target(cfg) is not None
                if not await maintain_backups(invite_mode=invite_mode):
                    await asyncio.sleep(interval)
                    continue
                # До sync_pool: освободившееся место на прокси достанется
                # аккаунтам, ждущим прокси, уже в этом же цикле.
                if not invite_mode:
                    await delete_idle_sessions(cfg, pool)
                skipped = await sync_pool(cfg, pool)
                working = [pool[name] for name in sorted(pool)]
                # Отчёт проверяем и до рассылки: если прошлый цикл затянулся за
                # report_time, отчёт уйдёт сразу, а не ещё через один длинный цикл.
                if working and report_due(cfg):
                    await send_daily_report(cfg, working)
                if working:
                    await resolve_alert("no_working", f"✅ Рассылка снова идёт: аккаунтов на связи {len(working)}")
                    await run_cycle(cfg, pool, skipped)
                    working = [pool[name] for name in sorted(pool)]
                else:
                    log.warning("Нет ни одного рабочего аккаунта — рассылка невозможна")
                    await alert(no_working_text(skipped), key="no_working", cooldown_hours=6)
                    if invite_mode:
                        await run_cycle(cfg, pool, skipped)
                    else:
                        write_report(skipped, pool)
                if working and report_due(cfg):
                    await send_daily_report(cfg, working)
                if working:
                    await check_proxy_expiry(cfg, working)
                interval = cfg.get("cycle_interval_seconds", 900)
            except Exception as e:
                log.exception("Необработанная ошибка в цикле рассылки, продолжаю работу")
                await alert(
                    f"💥 <b>Ошибка в цикле рассылки</b> (работа продолжается):\n<code>{esc(repr(e)[:500])}</code>",
                    key="cycle_error", cooldown_hours=1, fingerprint=repr(e)[:200],
                )
            log.info("Цикл завершён, следующий запуск через %s сек", interval)
            await asyncio.sleep(interval)
    finally:
        for name in list(pool):
            await _drop_from_pool(pool, name)


if __name__ == "__main__":
    with process_lock(LOCK_PATH):
        log.info("Папка клиента: %s", BASE_DIR)
        acquire_lock()
        try:
            asyncio.run(main())
        except Exception as e:
            # Под run_all.py о падении сообщает он (с последними строками вывода).
            if not os.environ.get("SEND3_TAGGED_BY_PARENT"):
                bot_alerts.send_alert_sync(
                    _alert_header() + f"🛑 <b>Рассылка упала</b>: <code>{esc(repr(e)[:500])}</code>"
                )
            raise
        finally:
            release_lock()
