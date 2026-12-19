"""
Бот управления send3: важные уведомления владельцу + продление прокси.

Настройки — send3/control_bot.json (общие для всех клиентов):
    {
      "token": "<токен от @BotFather>",
      "admin_usernames": ["alegator228"],   # кому можно пользоваться ботом
      "admin_ids": [],                      # или по id (если сменится юзернейм)
      "proxy_expiry_warn_hours": 48,        # за сколько часов до конца прокси предупредить
      "proxy_check_interval_minutes": 60,   # как часто проверять сроки
      "renew_periods": [5, 10, 20, 30, 60, 90]   # сроки продления на кнопках, дней
    }

Что умеет:
  /proxies  — все прокси всех клиентов: до какого числа оплачены, сколько
              аккаунтов на каждом, выбор отдельного адреса и групповое продление.
  /status   — по каждому клиенту: запущена ли рассылка, аккаунты, отправлено сегодня.
  /balance  — баланс Proxyline.
  /renew <ip> [<ip> ...] — продлить конкретные прокси.
  Раз в proxy_check_interval_minutes проверяет сроки прокси, на которых сидят
  аккаунты, и за proxy_expiry_warn_hours до конца присылает предупреждение с
   кнопкой «Выбрать адрес».

Уведомления от рассылки (нет рабочих аккаунтов, не хватает прокси, удалены
сессии, упал процесс…) шлёт сам broadcast.py через bot_alerts.py — сюда же.

Продление списывает деньги с баланса Proxyline, поэтому всегда в три шага:
что продлить → срок → подтверждение (с актуальными датами и балансом). Кнопка
подтверждения одноразовая — двойное нажатие не продлит дважды.

Запуск: python control_bot.py (run_all.py / start_all.bat запускают его сами).
"""

import asyncio
import errno
import hashlib
import logging
import logging.handlers
import os
import secrets
import sys
import time
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta
from pathlib import Path

import state_backups
from bot_alerts import (
    BOT_CHATS_PATH,
    BOT_CONFIG_PATH,
    DEFAULT_ADMIN_USERNAMES,
    ROOT_DIR,
    BotApiError,
    BotApiTransientError,
    bot_api,
    esc,
    fit,
    load_bot_config,
    read_json,
    send_alert_sync,
    write_json,
)
from clients import CLIENTS_DIR
from proxy_archive import archive_unused_proxies
from proxy_health import check_proxies
from proxies import (
    PROXYLINE_PANEL_URL,
    PROXYLINE_RENEW_PERIODS,
    ProxylineError,
    fetch_proxyline_balance,
    fetch_proxyline_proxies,
    find_proxyline_entry,
    load_proxies,
    parse_proxyline_date,
    proxy_key,
    renew_proxyline_proxies,
)
from session_locks import process_lock

# offset getUpdates, ожидающие подтверждения продления, о каких сроках уже
# предупредили, цена прошлого продления — см. State.
STATE_PATH = ROOT_DIR / "control_bot_state.json"
LOCK_PATH = ROOT_DIR / "control_bot.lock"
LOGS_DIR = ROOT_DIR / "logs"
AUTOSENDER_DIR = ROOT_DIR.parent / "autosenderNoPrem"
AUTOSENDER_CHECK_INTERVAL = 60
STATUS_SEND_TIMEOUT = 15

DEFAULT_WARN_HOURS = 48
DEFAULT_CHECK_MINUTES = 60
DEFAULT_PERIODS = [5, 10, 20, 30, 60, 90]
QUICK_RENEW_PERIODS = (5, 30)
PROXY_PICK_PAGE_SIZE = 8
# «Истекающие» для кнопки в /proxies — закончатся в ближайшие столько дней.
SOON_DAYS = 7
# Кнопки «Продлить» из уведомлений и /proxies живут столько, потом — «устарела».
PENDING_TTL = timedelta(days=3)
# Список прокси Proxyline кэшируем на минуту: у API лимит 50 запросов в минуту.
ENTRIES_CACHE_SECONDS = 60

BTN_PROXIES = "🌐 Прокси"
BTN_STATUS = "📊 Статус"
BTN_BALANCE = "💰 Баланс"
BTN_BACKUPS = "💾 Копии"
MAIN_KEYBOARD = {
    "keyboard": [[{"text": BTN_PROXIES}, {"text": BTN_STATUS}, {"text": BTN_BALANCE}], [{"text": BTN_BACKUPS}]],
    "resize_keyboard": True,
    "is_persistent": True,
}

LOGS_DIR.mkdir(exist_ok=True)
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
_file_handler = logging.handlers.TimedRotatingFileHandler(
    LOGS_DIR / "control_bot.log", when="midnight", backupCount=30, encoding="utf-8",
)
_file_handler.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(message)s"))
logging.getLogger().addHandler(_file_handler)
log = logging.getLogger("control_bot")

_token: str = ""


def api(method: str, params: dict | None = None, timeout: float = 30):
    return bot_api(_token, method, params, timeout)


# ---------------------------------------------------------------------------
# Состояние
# ---------------------------------------------------------------------------

class State:
    """control_bot_state.json:
        offset          — следующий update_id для getUpdates;
        pending         — {токен: набор прокси} за кнопками «Продлить»;
        expiry_notified — {"ip:port:date_end:этап": когда} — о чём уже предупредили;
        price_per_day   — {ключ Proxyline: $ за 1 прокси-день} по прошлому продлению;
        renewed         — {"ip:port": когда продлевали} — предупредить о повторе.
        proxy_health_failures — сбои связи, о которых уже пришло уведомление.
        autosender_running – последнее состояние процессов по профилям autosenderNoPrem.
    """

    def __init__(self) -> None:
        self.data = read_json(STATE_PATH)
        self.autosender_status_dirty = False
        for key in ("pending", "expiry_notified", "price_per_day", "renewed", "proxy_health_failures"):
            if not isinstance(self.data.get(key), dict):
                self.data[key] = {}
        self.data.setdefault("offset", 0)

    def __getitem__(self, key):
        return self.data[key]

    def save(self) -> None:
        # Чистим словари на месте, а не подменяем новыми: вызывающий код держит
        # ссылки на state["pending"] / state["expiry_notified"] и пишет в них дальше.
        now = datetime.now()
        pending = self.data["pending"]
        for k in [k for k, v in pending.items()
                  if not _parse_iso(v.get("at")) or now - _parse_iso(v.get("at")) >= PENDING_TTL]:
            del pending[k]
        cutoff = (now - timedelta(days=60)).isoformat(timespec="seconds")
        for key in ("expiry_notified", "renewed"):
            stored = self.data[key]
            for k in [k for k, v in stored.items() if str(v) < cutoff]:
                del stored[k]
        write_json(STATE_PATH, self.data)
        self.autosender_status_dirty = False


state: State


def proxy_health_report(rows: list, skipped: list) -> str:
    if not rows and not skipped:
        return "В конфигурациях нет прокси для проверки."
    lines = [
        "🌐 <b>Проверка связи с Telegram</b>",
        f"По конфигурациям прошли {sum(not r.errors for r in rows)} из {len(rows)} проверок.",
    ]
    totals: dict = defaultdict(Counter)
    for row in rows:
        totals[row.client]["total"] += 1
        totals[row.client]["ok"] += not row.errors
    lines += [f"• {esc(client)} – {n['ok']} из {n['total']}" for client, n in totals.items()]
    for row in rows:
        if row.errors:
            lines.append(f"❌ {esc(row.client)} <code>{esc(row.endpoint)}</code> – {esc(', '.join(row.errors))}")
    if skipped:
        lines.append("⚠️ Проверьте файлы прокси и привязок для " + ", ".join(map(esc, skipped)))
    return "\n".join(lines)


def publish_proxy_health(rows: list, skipped: list) -> None:
    previous = state["proxy_health_failures"]
    current = {r.key: r.client for r in rows if r.errors}
    current.update({key: client for key, client in previous.items() if client in skipped})
    changes = [
        f"{'❌' if r.errors else '✅'} {esc(r.client)} <code>{esc(r.endpoint)}</code> – "
        + (esc(", ".join(r.errors)) if r.errors else "Telegram снова отвечает")
        for r in rows if bool(r.errors) != (r.key in previous)
    ]
    if changes and not send_alert_sync(
        "🌐 <b>Изменилась доступность прокси</b>\n" + "\n".join(changes)
        + "\n\nПолная проверка – /checkproxies"
    ):
        return
    if previous != current:
        state.data["proxy_health_failures"] = current
        state.save()


class ProxyHealthMonitor:
    def __init__(self) -> None:
        self.executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="proxy-health")
        self.job = None
        self.chats: set[int] = set()
        self.scheduled = False

    def start(self, chat_id: int | None = None) -> None:
        if chat_id is None:
            self.scheduled = True
        else:
            self.chats.add(chat_id)
        if self.job is None:
            clients = [(ROOT_DIR.name, ROOT_DIR, read_json(ROOT_DIR / "config.json")), *iter_clients()]
            self.job = self.executor.submit(lambda: asyncio.run(check_proxies(clients)))

    def finish(self) -> None:
        if self.job is None or not self.job.done():
            return
        job, self.job = self.job, None
        chats, self.chats = self.chats, set()
        scheduled, self.scheduled = self.scheduled, False
        try:
            rows, skipped = job.result()
        except Exception:
            log.exception("Ошибка проверки связи через прокси")
            report = "⚠️ Не удалось завершить проверку прокси. Попробуй /checkproxies ещё раз."
        else:
            if scheduled:
                try:
                    publish_proxy_health(rows, skipped)
                except Exception:
                    log.exception("Ошибка сохранения результата автоматической проверки прокси")
            report = proxy_health_report(rows, skipped)
        for chat_id in chats:
            try:
                send(chat_id, report)
            except BotApiError as e:
                log.warning("Не удалось отправить результат проверки прокси: %s", e)


health: ProxyHealthMonitor


def _parse_iso(value) -> datetime | None:
    try:
        return datetime.fromisoformat(str(value))
    except (TypeError, ValueError):
        return None


def now_iso() -> str:
    return datetime.now().isoformat(timespec="seconds")


# ---------------------------------------------------------------------------
# Доступ
# ---------------------------------------------------------------------------

def _admins() -> tuple:
    cfg = load_bot_config()
    names = {str(n).lower().lstrip("@") for n in cfg.get("admin_usernames", DEFAULT_ADMIN_USERNAMES)}
    ids = set()
    for value in cfg.get("admin_ids", []):
        try:
            ids.add(int(value))
        except (TypeError, ValueError):
            pass
    return names, ids


def is_admin(user: dict) -> bool:
    names, ids = _admins()
    return user.get("id") in ids or (user.get("username") or "").lower() in names


def register_chat(user: dict, chat: dict) -> bool:
    """Запоминает чат админа — туда пойдут уведомления. True — впервые."""
    chats = read_json(BOT_CHATS_PATH)
    key = str(user["id"])
    entry = {"chat_id": chat["id"], "username": user.get("username")}
    old = chats.get(key)
    if isinstance(old, dict) and all(old.get(k) == v for k, v in entry.items()):
        return False
    chats[key] = {**entry, "since": (old or {}).get("since") or now_iso()}
    write_json(BOT_CHATS_PATH, chats)
    log.info("Чат админа @%s (%s) подключён к уведомлениям", user.get("username"), user["id"])
    return not old


def prune_chats() -> None:
    """Убирает из рассылки уведомлений тех, кого вычеркнули из админов."""
    names, ids = _admins()
    chats = read_json(BOT_CHATS_PATH)
    kept = {
        k: v for k, v in chats.items()
        if isinstance(v, dict) and (int(k) in ids or (v.get("username") or "").lower() in names)
    }
    if kept != chats:
        write_json(BOT_CHATS_PATH, kept)


# ---------------------------------------------------------------------------
# Отправка
# ---------------------------------------------------------------------------

def _split(text: str, limit: int = 4000) -> list:
    chunks, current = [], ""
    for line in text.split("\n"):
        if current and len(current) + len(line) + 1 > limit:
            chunks.append(current)
            current = ""
        current = f"{current}\n{line}" if current else line
    chunks.append(current)
    return [fit(c) for c in chunks]


def send(chat_id: int, text: str, buttons: list | None = None, keyboard: dict | None = None,
         *, retry_transient: bool = False) -> None:
    chunks = _split(text)
    timeout = STATUS_SEND_TIMEOUT if retry_transient else 30
    for i, chunk in enumerate(chunks):
        params = {"chat_id": chat_id, "text": chunk, "parse_mode": "HTML", "disable_web_page_preview": True}
        if i == len(chunks) - 1:
            if buttons:
                params["reply_markup"] = {"inline_keyboard": buttons}
            elif keyboard:
                params["reply_markup"] = keyboard
        try:
            api("sendMessage", params, timeout=timeout)
        except BotApiTransientError:
            if not retry_transient:
                raise
            time.sleep(1)
            api("sendMessage", params, timeout=timeout)


def edit(chat_id: int, message_id: int, text: str, buttons: list | None = None) -> None:
    params = {
        "chat_id": chat_id, "message_id": message_id, "text": fit(text),
        "parse_mode": "HTML", "disable_web_page_preview": True,
    }
    if buttons:
        params["reply_markup"] = {"inline_keyboard": buttons}
    try:
        api("editMessageText", params)
    except BotApiError as e:
        if "message is not modified" in str(e):
            return
        log.warning("Не удалось отредактировать сообщение (%s) — шлю новым", e)
        send(chat_id, text, buttons)


def answer_callback(cq: dict, text: str | None = None, alert: bool = False) -> None:
    params = {"callback_query_id": cq["id"]}
    if text:
        params.update(text=text, show_alert=alert)
    try:
        api("answerCallbackQuery", params)
    except BotApiError as e:
        log.warning("answerCallbackQuery: %s", e)


# ---------------------------------------------------------------------------
# Клиенты и их прокси
# ---------------------------------------------------------------------------

def iter_clients() -> list:
    if not CLIENTS_DIR.is_dir():
        return []
    result = []
    for path in sorted(CLIENTS_DIR.iterdir(), key=lambda p: p.name.lower()):
        if (path / "config.json").is_file():
            result.append((path.name, path, read_json(path / "config.json")))
    return result


def api_ref(api_key: str) -> str:
    """Ключ Proxyline в состоянии/кнопках — хэш, а не сам ключ."""
    return hashlib.sha256(api_key.encode()).hexdigest()[:10]


def api_key_by_ref(ref: str) -> str | None:
    for _, _, cfg in iter_clients():
        key = cfg.get("proxyline_api_key")
        if key and api_ref(key) == ref:
            return key
    return None


_entries_cache: dict = {}


def get_entries(api_key: str, force: bool = False) -> list:
    hit = _entries_cache.get(api_key)
    if hit and not force and time.monotonic() - hit[0] < ENTRIES_CACHE_SECONDS:
        return hit[1]
    entries = fetch_proxyline_proxies(api_key)
    _entries_cache[api_key] = (time.monotonic(), entries)
    return entries


def safe_balance(api_key: str) -> float | None:
    try:
        return fetch_proxyline_balance(api_key)
    except Exception as e:
        log.warning("Не удалось получить баланс Proxyline: %s", e)
        return None


def autosender_proxyline_key() -> str:
    key = os.environ.get("PROXYLINE_API_KEY", "").strip()
    if key:
        return key
    try:
        return (AUTOSENDER_DIR / "proxyline_api_key.txt").read_text(encoding="utf-8-sig").strip()
    except FileNotFoundError:
        return ""
    except (OSError, UnicodeError):
        log.exception("Не удалось прочитать ключ Proxyline для autosenderNoPrem")
        return ""


def autosender_proxy_load(directory: Path) -> Counter:
    load = Counter()
    for line in read_json(directory / "proxy_bindings.json").values():
        if not isinstance(line, str):
            continue
        parts = line.strip().split(":", 2)
        if len(parts) >= 2 and parts[1].isascii() and parts[1].isdigit():
            load[f"{parts[0]}:{int(parts[1])}"] += 1
    return load


def collect_rows(force: bool = False, *, include_autosender: bool = False) -> tuple:
    """Все прокси из proxies.txt всех клиентов с данными Proxyline.

    Возвращает (rows, errors): row = {client, proxy, key, accounts, api_key,
    entry, date_end, date_end_raw}; errors = {api_key: текст}, если Proxyline
    не ответил. accounts — сколько аккаунтов закреплено за прокси
    (proxy_assignments.json): «в работе» значит accounts > 0.
    """
    rows = []
    clients = iter_clients()
    if include_autosender and (AUTOSENDER_DIR / "proxies.txt").is_file():
        clients = [*clients,
                   ("autosenderNoPrem", AUTOSENDER_DIR, {"proxyline_api_key": autosender_proxyline_key()})]
    for name, cdir, cfg in clients:
        try:
            proxies = load_proxies(cdir / "proxies.txt", cfg.get("default_proxy_type", "socks5"))
        except Exception as e:
            log.error("[%s] Не удалось прочитать proxies.txt: %s", name, e)
            continue
        is_autosender = cdir == AUTOSENDER_DIR
        if is_autosender:
            load = autosender_proxy_load(cdir)
        else:
            pins = read_json(cdir / "proxy_assignments.json")
            load = Counter(v.get("proxy") if isinstance(v, dict) else v for v in pins.values())
        for proxy in proxies:
            if proxy["type"] == "mtproto":
                continue
            key = proxy_key(proxy)
            rows.append({
                "client": name, "proxy": proxy, "key": key, "accounts": load.get(key, 0),
                "api_key": cfg.get("proxyline_api_key") or None,
                "entry": None, "date_end": None, "date_end_raw": None,
                "renewable": not is_autosender,
            })

    errors = {}
    for api_key in {r["api_key"] for r in rows if r["api_key"]}:
        try:
            entries = get_entries(api_key, force)
        except Exception as e:
            log.error("Proxyline: не удалось получить список прокси: %s", e)
            errors[api_key] = str(e)
            continue
        for r in rows:
            if r["api_key"] != api_key:
                continue
            entry = find_proxyline_entry(r["proxy"], entries)
            if entry is not None:
                r["entry"] = entry
                r["date_end_raw"] = str(entry.get("date_end") or "")
                r["date_end"] = parse_proxyline_date(r["date_end_raw"])
    return rows, errors


def fmt_dt(dt: datetime) -> str:
    return dt.strftime("%d.%m %H:%M")


def fmt_left(dt: datetime, now: datetime) -> str:
    seconds = (dt - now).total_seconds()
    if seconds <= 0:
        return "закончился"
    hours = seconds / 3600
    if hours < 48:
        return f"через {max(int(hours), 1)} ч"
    return f"через {int(hours // 24)} дн."


def fmt_money(value: float | None) -> str:
    return "?" if value is None else f"${value:.2f}"


def warn_delta() -> timedelta:
    try:
        hours = float(load_bot_config().get("proxy_expiry_warn_hours", DEFAULT_WARN_HOURS))
    except (TypeError, ValueError):
        hours = DEFAULT_WARN_HOURS
    return timedelta(hours=hours)


def icon_for(row: dict, now: datetime, warn: timedelta) -> str:
    if row["date_end"] is None:
        return "❓"
    left = row["date_end"] - now
    if left.total_seconds() <= 0:
        return "❌"
    if left <= warn:
        return "⚠️"
    if left <= timedelta(days=SOON_DAYS):
        return "🟡"
    return "✅"


def renew_periods() -> list:
    periods = load_bot_config().get("renew_periods", DEFAULT_PERIODS)
    valid = [int(p) for p in periods if str(p).isdigit() and int(p) in PROXYLINE_RENEW_PERIODS]
    return valid or DEFAULT_PERIODS


# ---------------------------------------------------------------------------
# Наборы прокси за кнопками
# ---------------------------------------------------------------------------

def make_pending(rows: list, label: str) -> str | None:
    """Сохраняет набор прокси (одного ключа Proxyline) под коротким токеном для
    callback_data. Прокси, которых нет в Proxyline, пропускаются."""
    items, seen = [], set()
    for r in sorted(rows, key=lambda r: (r["date_end"] or datetime.max, r["client"], r["key"])):
        if not r["entry"] or r["entry"].get("id") in seen:
            continue
        seen.add(r["entry"]["id"])
        items.append({
            "id": r["entry"]["id"], "addr": r["proxy"]["addr"], "port": r["proxy"]["port"],
            "client": r["client"],
        })
    if not items:
        return None
    token = secrets.token_hex(4)
    state["pending"][token] = {
        "api": api_ref(rows[0]["api_key"]), "items": items, "label": label, "at": now_iso(),
    }
    state.save()
    return token


def _by_api_key(rows: list) -> dict:
    groups = defaultdict(list)
    for r in rows:
        if r["api_key"] and r["entry"]:
            groups[r["api_key"]].append(r)
    return groups


def _item_key(item: dict) -> str:
    return f"{item['addr']}:{item['port']}"


# ---------------------------------------------------------------------------
# Экраны
# ---------------------------------------------------------------------------

HELP_TEXT = (
    "🤖 <b>Бот управления send3</b>\n\n"
    "Сюда приходят важные уведомления рассылки: прокси скоро закончатся, не хватает "
    "прокси, нет рабочих аккаунтов, удалены сессии, процесс упал.\n\n"
    f"{BTN_PROXIES} – /proxies – сроки прокси и выбор адреса для продления\n"
    f"{BTN_STATUS} – /status – рассылки send3 и autosenderNoPrem\n"
    f"{BTN_BACKUPS} – /backups – проверка и восстановление файлов\n"
    f"{BTN_BALANCE} — /balance — баланс Proxyline\n"
    "/checkproxies – проверить связь с Telegram через прокси\n"
    "/renew <code>ip</code> [<code>ip</code> …] — продлить конкретные прокси\n\n"
    "Продление всегда спрашивает срок и подтверждение — деньги спишутся с баланса Proxyline."
)


def proxies_view() -> tuple:
    rows, errors = collect_rows(include_autosender=True)
    buttons = [[{"text": "Проверить связь", "callback_data": "proxycheck"}]]
    if not rows:
        return "Нет прокси для показа сроков Proxyline.", buttons
    now, warn = datetime.now(), warn_delta()
    lines = ["🌐 <b>Прокси клиентов</b>"]
    renewable_rows = [r for r in rows if r.get("renewable", True)]
    groups = _by_api_key(renewable_rows)
    for api_key in sorted({r["api_key"] for r in renewable_rows if r["api_key"]}):
        clients = sorted({r["client"] for r in renewable_rows if r["api_key"] == api_key})
        suffix = f" ({', '.join(clients)})" if len(groups) > 1 else ""
        lines.append(f"💰 Баланс Proxyline{esc(suffix)}: <b>{fmt_money(safe_balance(api_key))}</b>")

    by_client = defaultdict(list)
    for r in rows:
        by_client[r["client"]].append(r)
    for client, crow in by_client.items():
        crow.sort(key=lambda r: (r["date_end"] or datetime.max, r["key"]))
        accounts = sum(r["accounts"] for r in crow)
        lines += ["", f"<b>{esc(client)}</b> — {len(crow)} шт., аккаунтов на них: {accounts}"]
        for r in crow:
            parts = [f"{icon_for(r, now, warn)} <code>{esc(r['key'])}</code>"]
            if r["date_end"]:
                parts.append(f"до {fmt_dt(r['date_end'])} ({fmt_left(r['date_end'], now)})")
            elif not r["api_key"]:
                parts.append("нет ключа Proxyline")
            elif r["api_key"] in errors:
                parts.append("Proxyline не ответил")
            elif r["entry"] is not None:
                parts.append("срок недоступен")
            else:
                parts.append("не найден в Proxyline")
            parts.append(f"{r['accounts']} акк." if r["accounts"] else "свободен")
            lines.append(" · ".join(parts))
    for err in sorted(set(errors.values())):
        lines += ["", f"⚠️ Proxyline: {esc(err)}"]
    lines += ["", "✅ больше недели · 🟡 меньше недели · ⚠️ скоро · ❌ закончился · ❓ не найден в Proxyline"]

    for api_key, grows in groups.items():
        soon = [
            r for r in grows
            if r["accounts"] and r["date_end"] and r["date_end"] - now <= timedelta(days=SOON_DAYS)
        ]
        token = make_pending(soon, f"в работе, кончаются за {SOON_DAYS} дн.") if soon else None
        if token:
            n = len(state["pending"][token]["items"])
            buttons.append([{"text": f"🔄 Все истекающие за {SOON_DAYS} дн. ({n})", "callback_data": f"sel:{token}"}])
        for client in sorted({r["client"] for r in grows}):
            token = make_pending([r for r in grows if r["client"] == client], f"все прокси {client}")
            if not token:
                continue
            n = len(state["pending"][token]["items"])
            buttons.append([
                {"text": f"Выбрать адрес · {client}", "callback_data": f"pick:{token}"},
                {"text": f"🔄 {client}: все ({n})", "callback_data": f"sel:{token}"},
            ])
    return "\n".join(lines), buttons or None


def balance_view() -> str:
    keys = defaultdict(list)
    for name, _, cfg in iter_clients():
        if cfg.get("proxyline_api_key"):
            keys[cfg["proxyline_api_key"]].append(name)
    if not keys:
        return "Ни в одном config.json клиентов нет proxyline_api_key."
    lines = []
    for api_key, clients in keys.items():
        label = f" ({', '.join(clients)})" if len(keys) > 1 else ""
        lines.append(f"💰 Баланс Proxyline{esc(label)}: <b>{fmt_money(safe_balance(api_key))}</b>")
        price = state["price_per_day"].get(api_ref(api_key))
        if price:
            lines.append(f"Прошлое продление: ≈ ${price * 30:.2f} за прокси на 30 дн.")
    lines.append(f"Пополнить: {PROXYLINE_PANEL_URL}")
    return "\n".join(lines)


def _pid_alive(pid: int) -> bool:
    """Как в broadcast.py: жив ли процесс с этим PID (Windows и прочие)."""
    if pid <= 0:
        return False
    if sys.platform == "win32":
        import ctypes

        kernel32 = ctypes.windll.kernel32
        handle = kernel32.OpenProcess(0x1000, False, pid)  # PROCESS_QUERY_LIMITED_INFORMATION
        if not handle:
            return False
        try:
            code = ctypes.c_ulong()
            if kernel32.GetExitCodeProcess(handle, ctypes.byref(code)):
                return code.value == 259  # STILL_ACTIVE
            return True
        finally:
            kernel32.CloseHandle(handle)
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    return True


def _lock_pid(path: Path) -> int:
    try:
        return int(path.read_text(encoding="utf-8").strip())
    except (OSError, ValueError):
        return 0


def autosender_running(directory: Path) -> bool | None:
    """Проверяет блокировку, которую autosenderNoPrem держит до выхода."""
    try:
        if not directory.is_dir():
            return None
        with (directory / "auto_senderNoPrem.lock").open("rb", buffering=0) as lock:
            try:
                if os.name == "nt":
                    # Windows запрещает чтение заблокированного байта даже за EOF.
                    # Чтение не захватывает блокировку, нужную отправщику при старте.
                    lock.read(1)
                else:
                    import fcntl

                    fcntl.flock(lock.fileno(), fcntl.LOCK_SH | fcntl.LOCK_NB)
            except OSError as e:
                return True if e.errno in (errno.EACCES, errno.EAGAIN, errno.EDEADLK) else None
    except FileNotFoundError:
        return False
    except OSError:
        return None
    return False


def autosender_profiles() -> list[tuple[str, Path]]:
    profiles = [("", AUTOSENDER_DIR)]
    try:
        directories = sorted((AUTOSENDER_DIR / "clients").iterdir())
    except FileNotFoundError:
        return profiles
    profiles.extend((path.name, path) for path in directories if (path / "settings.json").is_file())
    return profiles


def autosender_label(profile: str) -> str:
    return f"autosenderNoPrem / {esc(profile)}" if profile else "autosenderNoPrem"


def autosender_profile_status(profile: str, directory: Path, today: str) -> list[str]:
    running = autosender_running(directory)
    label = autosender_label(profile)
    if running is None:
        return [f"⚪ <b>{label}</b> – статус недоступен"]

    icon, description = ("🟢", "запущен") if running else ("🔴", "не запущен")
    status = f"{icon} <b>{label}</b> – {description}"
    try:
        sessions = sum(
            1 for path in (directory / "sessions").glob("*.session")
            if path.suffix == ".session" and path.is_file()
            and "conflict" not in path.stem.lower() and "конфликт" not in path.stem.lower()
        )
    except OSError:
        sessions = "?"
    try:
        sent_today = sending_accounts = 0
        for path in (directory / "send_logs").glob(f"*_{today}.txt"):
            with path.open(encoding="utf-8") as log_file:
                count = sum(1 for line in log_file if line.strip())
            sent_today += count
            sending_accounts += count > 0
    except (OSError, UnicodeError):
        sent_today = sending_accounts = "?"
    return [status, f"сессий: {sessions} · отправляли сегодня: {sending_accounts} · отправлено сегодня: {sent_today}"]


def autosender_status(today: str) -> list[str]:
    try:
        profiles = autosender_profiles()
    except OSError:
        log.exception("Не удалось прочитать список профилей autosenderNoPrem")
        return ["⚪ <b>autosenderNoPrem</b> – список профилей недоступен"]
    lines = []
    for profile, directory in profiles:
        if lines:
            lines.append("")
        lines.extend(autosender_profile_status(profile, directory, today))
    return lines


def check_autosender() -> None:
    stored = state.data.get("autosender_running")
    if isinstance(stored, bool):
        previous = {"": stored}
    else:
        previous = stored if isinstance(stored, dict) else {}
    observed = {profile: autosender_running(directory) for profile, directory in autosender_profiles()}
    # При недоступном каталоге сохраняем последнее известное состояние всех профилей.
    if all(running is None for running in observed.values()):
        return
    current = {profile: previous[profile] for profile in observed if profile in previous}
    for profile, running in observed.items():
        last_running = previous.get(profile)
        if running is None or running == last_running:
            continue
        if isinstance(last_running, bool):
            status = "🟢 снова запущен" if running else "🔴 остановился"
            if not send_alert_sync(f"<b>{autosender_label(profile)}</b> – {status}"):
                continue
        current[profile] = running
    if current != stored:
        state.data["autosender_running"] = current
        state.autosender_status_dirty = True
    if state.autosender_status_dirty:
        state.save()


def status_view() -> str:
    today = date.today().isoformat()
    lines = ["📊 <b>Статус клиентов</b>"]
    clients = iter_clients()
    if (ROOT_DIR / "config.json").is_file():
        clients.insert(0, ("send3 / основной", ROOT_DIR, read_json(ROOT_DIR / "config.json")))
    for name, cdir, cfg in clients:
        running = _pid_alive(_lock_pid(cdir / "broadcast.lock"))
        sessions_dir = cdir / "sessions"
        sessions = len(list(sessions_dir.glob("*.session"))) if sessions_dir.is_dir() else 0
        sent_today = read_json(cdir / "daily_sent.json").get(today, 0)
        try:
            n_proxies = len(load_proxies(cdir / "proxies.txt", cfg.get("default_proxy_type", "socks5")))
        except Exception:
            n_proxies = "?"
        lines += ["", f"{'🟢' if running else '🔴'} <b>{esc(name)}</b> – {'запущен' if running else 'не запущен'}"]
        details = [f"сессий: {sessions}", f"прокси: {n_proxies}", f"отправлено сегодня: {sent_today}"]
        latest = read_json(cdir / "reports" / "latest.json")
        run_at = _parse_iso(latest.get("run_at"))
        if run_at and "accounts_connected" not in latest:
            details.append(
                f"в последнем цикле работало {latest.get('accounts_working', '?')}/{latest.get('accounts_total', '?')} "
                f"({run_at.strftime('%d.%m %H:%M')})"
            )
        lines.append(" · ".join(details))
        if run_at and "accounts_connected" in latest:
            action = (f"приглашали {latest.get('accounts_inviting', '?')}" if latest.get("mode") == "invite"
                      else f"отправляли {latest.get('accounts_sending', '?')}")
            lines.append(
                f"Последний цикл ({run_at.strftime('%d.%m %H:%M')}) – "
                f"на связи {latest['accounts_connected']} · {action} · "
                f"ограничены Telegram {latest.get('accounts_restricted', '?')}"
            )
        invites = latest.get("invitations")
        if isinstance(invites, dict):
            remaining = invites.get("remaining")
            lines.append(
                f"Приглашения за цикл – добавлено {esc(invites.get('invited', 0))} · "
                f"уже в группе {esc(invites.get('already_member', 0))} · "
                f"пропущено {esc(invites.get('skipped', 0))} · ошибок {esc(invites.get('errors', 0))} · "
                f"осталось {esc(remaining) if remaining is not None else '?'}"
            )
        activity = latest.get("account_activity")
        if isinstance(activity, dict):
            counters = (
                ("messages", "реплик"), ("read", "прочтений"), ("reactions", "реакций"),
                ("joined", "вступлений"), ("requests", "заявок"), ("errors", "ошибок"),
            )
            totals = " · ".join(f"{label} {esc(activity.get(key, 0))}" for key, label in counters)
            lines.append(f"Диалоги и каналы за цикл – {totals}")
        statuses = Counter(a.get("status") for a in latest.get("accounts", []) if isinstance(a, dict))
        if statuses.get("no_proxy_capacity"):
            lines.append(f"⚠️ не хватило прокси: {statuses['no_proxy_capacity']} акк.")
    lines.extend(["", *autosender_status(today)])
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Продление
# ---------------------------------------------------------------------------

def proxy_picker(token: str, page: int) -> tuple:
    items = state["pending"][token]["items"]
    start = page * PROXY_PICK_PAGE_SIZE
    stop = min(start + PROXY_PICK_PAGE_SIZE, len(items))
    buttons = [
        [{"text": f"{_item_key(item)} · {item['client']}", "callback_data": f"one:{token}:{index}"}]
        for index, item in enumerate(items[start:stop], start)
    ]
    navigation = []
    if page:
        navigation.append({"text": "‹ Назад", "callback_data": f"pick:{token}:{page - 1}"})
    if stop < len(items):
        navigation.append({"text": "Вперёд ›", "callback_data": f"pick:{token}:{page + 1}"})
    text = "Какой адрес продлить?"
    if navigation:
        buttons.append(navigation)
        pages = (len(items) + PROXY_PICK_PAGE_SIZE - 1) // PROXY_PICK_PAGE_SIZE
        text += f"\nСтраница {page + 1} из {pages}"
    return text, buttons


def _items_text(items: list, entries: list | None, now: datetime) -> list:
    lines = []
    for item in items:
        line = f"• {esc(item['client'])} <code>{esc(_item_key(item))}</code>"
        entry = find_proxyline_entry({"addr": item["addr"], "port": item["port"]}, entries) if entries else None
        end = parse_proxyline_date(entry.get("date_end")) if entry else None
        if end:
            line += f" — до {fmt_dt(end)} ({fmt_left(end, now)})"
        lines.append(line)
    return lines


def period_screen(token: str) -> tuple:
    flow = state["pending"][token]
    items = flow["items"]
    text = (
        f"🔄 <b>Продление: {len(items)} прокси</b> ({esc(flow['label'])})\n"
        + "\n".join(_items_text(items, None, datetime.now()))
        + "\n\nНа какой срок продлить?"
    )
    buttons, row = [], []
    for days in renew_periods():
        row.append({"text": f"{days} дн.", "callback_data": f"per:{token}:{days}"})
        if len(row) == 3:
            buttons.append(row)
            row = []
    if row:
        buttons.append(row)
    buttons.append([{"text": "✖️ Отмена", "callback_data": f"x:{token}"}])
    return text, buttons


def confirm_screen(token: str, days: int) -> tuple:
    flow = state["pending"][token]
    items = flow["items"]
    api_key = api_key_by_ref(flow["api"])
    now = datetime.now()
    try:
        entries = get_entries(api_key, force=True) if api_key else None
    except Exception as e:
        log.warning("Proxyline: %s", e)
        entries = None
    balance = safe_balance(api_key) if api_key else None
    lines = [f"❓ <b>Продлить {len(items)} прокси на {days} дн.?</b>", ""]
    lines += _items_text(items, entries, now)
    lines += ["", f"💰 Баланс Proxyline: <b>{fmt_money(balance)}</b>"]
    price = state["price_per_day"].get(flow["api"])
    if price:
        lines.append(f"≈ ${price * len(items) * days:.2f} по цене прошлого продления")
    else:
        lines.append("Цену Proxyline заранее не сообщает — сумма спишется с баланса.")
    recent = []
    for item in items:
        at = _parse_iso(state["renewed"].get(_item_key(item)))
        if at and now - at < timedelta(hours=24):
            recent.append(f"<code>{esc(_item_key(item))}</code> — {max(int((now - at).total_seconds() // 60), 1)} мин назад")
    if recent:
        lines += ["", "⚠️ <b>Эти прокси уже продлевались:</b>"] + recent
    buttons = [
        [{"text": f"✅ Да, продлить на {days} дн.", "callback_data": f"ok:{token}:{days}"}],
        [{"text": "⬅️ Другой срок", "callback_data": f"back:{token}"},
         {"text": "✖️ Отмена", "callback_data": f"x:{token}"}],
    ]
    return "\n".join(lines), buttons


def do_renew(flow: dict, days: int) -> str:
    items = flow["items"]
    api_key = api_key_by_ref(flow["api"])
    if not api_key:
        return "❌ Ключ Proxyline этих прокси больше не найден ни в одном config.json."
    ids = [item["id"] for item in items]
    try:
        before = get_entries(api_key, force=True)
    except Exception:
        before = None
    balance_before = safe_balance(api_key)

    log.info("Продление в Proxyline: %s прокси (%s) на %s дн.", len(ids), ids, days)
    try:
        response = renew_proxyline_proxies(api_key, ids, days)
    except ProxylineError as e:
        log.error("Proxyline отказал в продлении: %s", e)
        return (
            f"❌ <b>Не продлено</b>: {esc(e)}\n\n"
            f"💰 Баланс: {fmt_money(balance_before)}\nПополнить: {PROXYLINE_PANEL_URL}"
        )
    except Exception as e:
        log.error("Продление: нет ответа от Proxyline: %s", e)
        return (
            f"⚠️ Не дождался ответа Proxyline ({esc(e)}). Продлилось или нет — неизвестно: "
            "открой 🌐 Прокси через минуту и посмотри даты, прежде чем продлевать снова."
        )
    log.info("Proxyline ответил на продление: %s", str(response)[:1000])
    for item in items:
        state["renewed"][_item_key(item)] = now_iso()
    state.save()

    time.sleep(2)  # даём Proxyline обновить даты
    try:
        after = get_entries(api_key, force=True)
    except Exception:
        after = None
    balance_after = safe_balance(api_key)

    lines, changed = [], 0
    for item in items:
        proxy = {"addr": item["addr"], "port": item["port"]}
        old_e = find_proxyline_entry(proxy, before) if before else None
        new_e = find_proxyline_entry(proxy, after) if after else None
        old_end = parse_proxyline_date(old_e.get("date_end")) if old_e else None
        new_end = parse_proxyline_date(new_e.get("date_end")) if new_e else None
        line = f"• {esc(item['client'])} <code>{esc(_item_key(item))}</code>: "
        if old_end and new_end and new_end > old_end:
            changed += 1
            line += f"{old_end.strftime('%d.%m')} → <b>{new_end.strftime('%d.%m.%Y')}</b>"
        elif new_end:
            line += f"до {new_end.strftime('%d.%m.%Y')} (не изменилась)"
        else:
            line += "дату не проверить"
        lines.append(line)

    if changed == len(items):
        head = f"✅ <b>Продлено {len(items)} прокси на {days} дн.</b>"
    elif changed:
        head = f"⚠️ <b>Продлено {changed} из {len(items)} прокси</b> — проверь остальные в панели"
    else:
        head = (
            "⚠️ <b>Proxyline ответил без ошибки, но сроки не изменились</b> — "
            f"проверь панель: {PROXYLINE_PANEL_URL}"
        )
    money = f"💰 Баланс: {fmt_money(balance_before)} → <b>{fmt_money(balance_after)}</b>"
    if balance_before is not None and balance_after is not None and balance_before > balance_after:
        cost = balance_before - balance_after
        money = f"💸 Списано ${cost:.2f} · " + money
        if changed:
            state["price_per_day"][flow["api"]] = cost / (changed * days)
            state.save()
    return "\n".join([head, money, ""] + lines)


def renew_command(chat_id: int, args: list) -> None:
    if not args:
        send(chat_id, "Напиши, какие прокси продлить: /renew <code>1.2.3.4</code> [<code>5.6.7.8:1234</code> …]\n"
                      "Или открой 🌐 Прокси и нажми «Выбрать адрес» рядом с нужным клиентом.")
        return
    rows, errors = collect_rows()
    chosen, unknown = [], []
    for arg in args:
        arg = arg.strip().strip(",")
        match = [r for r in rows if r["entry"] and (r["key"] == arg or r["proxy"]["addr"] == arg)]
        if match:
            chosen += match
        else:
            unknown.append(arg)
    if unknown:
        hint = f" (Proxyline: {esc(next(iter(errors.values())))})" if errors else ""
        send(chat_id, "❓ Не нашёл в proxies.txt клиентов среди прокси Proxyline: "
                      + ", ".join(f"<code>{esc(u)}</code>" for u in unknown) + hint)
        if not chosen:
            return
    groups = _by_api_key(chosen)
    if len(groups) > 1:
        send(chat_id, "Эти прокси с разных аккаунтов Proxyline — продли их отдельными командами.")
        return
    token = make_pending(chosen, "выбранные вручную")
    text, buttons = period_screen(token)
    send(chat_id, text, buttons)


# ---------------------------------------------------------------------------
# Обработка апдейтов
# ---------------------------------------------------------------------------

# В callback_data передаём одноразовый токен, а не путь или содержимое копии.
# Перезапуск бота закрывает все незавершённые диалоги восстановления.
_backup_actions = {}


def backup_button(chat_id, label, action, *args):
    now = time.monotonic()
    for key in [k for k, item in _backup_actions.items() if item[0] <= now]:
        del _backup_actions[key]
    token = secrets.token_hex(12)
    _backup_actions[token] = (now + 600, chat_id, action, args)
    return [{"text": label, "callback_data": "backup:" + token}]


def backup_profiles():
    profiles = [(name, folder) for name, folder, _ in iter_clients()]
    if (ROOT_DIR / "config.json").is_file():
        profiles.insert(0, ("send3 / основной", ROOT_DIR))
    return profiles


def backups_view(chat_id):
    buttons = [backup_button(chat_id, name, "files", folder) for name, folder in backup_profiles()]
    return "💾 <b>Резервные копии</b>\nВыберите профиль для проверки.", buttons


def backup_screen(chat_id, action, folder, filename=None, day=None, signature=None):
    names = {path: name for name, path in backup_profiles()}
    if folder not in names:
        raise state_backups.BackupError("Профиль больше не доступен")
    lines = [f"💾 <b>{esc(names[folder])}</b>"]
    buttons = []
    if action == "files":
        lines.append("Состояние файлов и число дневных копий")
        for name in state_backups.FILES:
            path = folder / name
            try:
                data = state_backups.read_map(path)
                info = f"{len(data)} записей" if path.exists() else "ещё не создан"
            except (OSError, state_backups.BackupError):
                info = "⚠️ ошибка проверки"
            versions = state_backups.days(path)
            lines.append(f"<code>{name}</code> – {info}, копий {len(versions)}")
            if versions:
                buttons.append(backup_button(chat_id, "Проверить " + name, "versions", folder, name))
        buttons.append(backup_button(chat_id, "Обновить", "files", folder))
        buttons.append(backup_button(chat_id, "Все профили", "profiles"))
        return "\n".join(lines), buttons

    if filename not in state_backups.FILES:
        raise state_backups.BackupError("Файл не найден")
    path = folder / filename
    lines.append(f"<code>{filename}</code>")
    if action == "versions":
        lines.append("Проверка содержимого и SHA-256")
        for version in state_backups.days(path):
            try:
                count = state_backups.verify(path, version)
            except (OSError, state_backups.BackupError):
                lines.append(f"❌ {version} – копия повреждена или недоступна")
                continue
            lines.append(f"✅ {version} – {count} записей")
            buttons.append(backup_button(chat_id, "Сравнить " + version, "compare", folder, filename, version))
    elif action == "compare":
        plan = state_backups.compare(path, day)
        current = plan.current_count if plan.current_count is not None else "нет исправного файла"
        lines.extend([f"Сейчас – {current}", f"Копия за {day} – {plan.backup_count}",
                      f"После восстановления – {len(plan.data)}"])
        if filename in (*state_backups.HISTORIES, "invalid_friends.json", "autoreplied.json"):
            lines.append("Новые записи сохранятся. Из копии добавятся только отсутствующие ключи.")
        else:
            lines.append("Копия заменит рабочие данные. Более поздние изменения могут быть потеряны.")
        lines.append("Исходный файл сохранится в backups/before_restore. Остановите рассылку этого профиля.")
        buttons.append(backup_button(chat_id, "Подтвердить восстановление", "restore",
                                     folder, filename, day, plan.signature))
        confirm_token = buttons[-1][0]["callback_data"].split(":")[1]
        buttons.append(backup_button(chat_id, "Отмена", "cancel", confirm_token, folder, filename))
    elif action == "restore":
        count = state_backups.restore(path, day, signature)
        lines.append(f"✅ Восстановлено из копии за {day}. Записей – {count}.")
    buttons.append(backup_button(chat_id, "К файлам", "files", folder))
    return "\n".join(lines), buttons


def backup_callback(cq, token):
    msg = cq["message"]
    chat = msg["chat"]
    item = _backup_actions.get(token)
    if (chat.get("type") != "private" or not item or item[1] != chat["id"]
            or item[0] <= time.monotonic()):
        answer_callback(cq, "Откройте /backups заново в личном чате", alert=True)
        return
    _, chat_id, action, args = _backup_actions.pop(token)
    if action == "cancel":
        _backup_actions.pop(args[0], None)
        action, args = "versions", args[1:]
    answer_callback(cq)
    try:
        if action == "profiles":
            body, buttons = backups_view(chat_id)
        else:
            body, buttons = backup_screen(chat_id, action, *args)
    except state_backups.BackupError as exc:
        body, buttons = "⚠️ " + esc(exc), [backup_button(chat_id, "К профилям", "profiles")]
    except (OSError, RuntimeError) as exc:
        log.warning("Не удалось обработать копию (%s)", type(exc).__name__)
        body, buttons = "⚠️ Ошибка доступа к файлам. Повторите /backups.", []
    edit(chat_id, msg["message_id"], body, buttons)


def handle_message(msg: dict) -> None:
    chat = msg.get("chat") or {}
    user = msg.get("from") or {}
    if chat.get("type") != "private" or not user.get("id"):
        return
    chat_id = chat["id"]
    text = (msg.get("text") or "").strip()
    if not is_admin(user):
        log.warning("Сообщение от не-админа @%s (%s): %r", user.get("username"), user.get("id"), text[:100])
        send(chat_id, "⛔ Нет доступа.")
        return
    first_time = register_chat(user, chat)

    parts = text.split()
    command = parts[0].split("@")[0].lower() if parts else ""
    args = parts[1:]
    if command in ("/start", "/help"):
        intro = "✅ Теперь все важные уведомления рассылки будут приходить сюда.\n\n" if first_time else ""
        send(chat_id, intro + HELP_TEXT, keyboard=MAIN_KEYBOARD)
    elif command == "/proxies" or text == BTN_PROXIES:
        send(chat_id, "⏳ Смотрю прокси в Proxyline…")
        body, buttons = proxies_view()
        send(chat_id, body, buttons)
    elif command == "/status" or text == BTN_STATUS:
        send(chat_id, status_view(), retry_transient=True)
    elif command == "/backups" or text == BTN_BACKUPS:
        send(chat_id, *backups_view(chat_id))
    elif command == "/balance" or text == BTN_BALANCE:
        send(chat_id, balance_view())
    elif command == "/renew":
        renew_command(chat_id, args)
    elif command == "/checkproxies":
        health.start(chat_id)
        send(chat_id, "⏳ Проверяю связь с Telegram через настроенные прокси.")
    else:
        send(chat_id, HELP_TEXT, keyboard=MAIN_KEYBOARD)


def handle_callback(cq: dict) -> None:
    user = cq.get("from") or {}
    msg = cq.get("message") or {}
    chat = msg.get("chat") or {}
    chat_id = chat.get("id")
    message_id = msg.get("message_id")
    if not is_admin(user):
        answer_callback(cq, "⛔ Нет доступа", alert=True)
        return
    if chat_id is None:
        answer_callback(cq)
        return
    action, _, rest = (cq.get("data") or "").partition(":")
    token, _, value = rest.partition(":")

    if action == "backup":
        backup_callback(cq, token)
        return

    if action == "list":
        answer_callback(cq)
        body, buttons = proxies_view()
        send(chat_id, body, buttons)
        return

    if action == "proxycheck":
        if chat.get("type") != "private":
            answer_callback(cq, "Открой личный чат с ботом", alert=True)
            return
        health.start(chat_id)
        answer_callback(cq, "Проверяю связь с Telegram…")
        return

    pending = state["pending"].get(token)
    if pending is None:
        answer_callback(cq, "Кнопка устарела или уже нажата — открой 🌐 Прокси заново.", alert=True)
        return

    if action == "pick":
        if value and not value.isdecimal():
            answer_callback(cq, "Такой страницы нет", alert=True)
            return
        page = int(value) if value else 0
        if page * PROXY_PICK_PAGE_SIZE >= len(pending["items"]):
            answer_callback(cq, "Такой страницы нет", alert=True)
            return
        answer_callback(cq)
        text, buttons = proxy_picker(token, page)
        if value:
            edit(chat_id, message_id, text, buttons)
        else:
            send(chat_id, text, buttons)
    elif action in ("sel", "quick", "one"):
        quick_days = None
        flow = {**pending, "at": now_iso()}
        if action == "quick":
            if value not in {str(days) for days in QUICK_RENEW_PERIODS}:
                answer_callback(cq, "Такого срока нет", alert=True)
                return
            quick_days = int(value)
        elif action == "one":
            if not value.isdecimal() or int(value) >= len(pending["items"]):
                answer_callback(cq, "Такого адреса нет", alert=True)
                return
            flow["items"] = [pending["items"][int(value)]]
            flow["label"] = "выбранный адрес"
        # Отдельный набор под этот диалог: кнопка из уведомления остаётся живой,
        # а «Да, продлить» в этом диалоге — одноразовой.
        answer_callback(cq, "Проверяю даты и баланс…" if quick_days else None)
        flow_token = secrets.token_hex(4)
        state["pending"][flow_token] = flow
        state.save()
        if quick_days is None:
            text, buttons = period_screen(flow_token)
        else:
            text, buttons = confirm_screen(flow_token, quick_days)
        send(chat_id, text, buttons)
    elif action == "back":
        answer_callback(cq)
        text, buttons = period_screen(token)
        edit(chat_id, message_id, text, buttons)
    elif action == "per":
        if not value.isdecimal() or int(value) not in PROXYLINE_RENEW_PERIODS:
            answer_callback(cq, "Такого срока нет", alert=True)
            return
        answer_callback(cq, "Проверяю даты и баланс…")
        text, buttons = confirm_screen(token, int(value))
        edit(chat_id, message_id, text, buttons)
    elif action == "ok":
        if not value.isdecimal() or int(value) not in PROXYLINE_RENEW_PERIODS:
            answer_callback(cq, "Такого срока нет", alert=True)
            return
        # Снимаем набор ДО запроса в Proxyline: повторное нажатие (или повторная
        # доставка апдейта после перезапуска) уже ничего не продлит.
        flow = state["pending"].pop(token)
        state.save()
        answer_callback(cq, "Продлеваю…")
        edit(chat_id, message_id, "⏳ Продлеваю в Proxyline…")
        try:
            result = do_renew(flow, int(value))
        except Exception as e:
            log.exception("Ошибка продления")
            result = (f"⚠️ Ошибка во время продления: {esc(e)}. Открой 🌐 Прокси и проверь даты, "
                      "прежде чем продлевать снова.")
        edit(chat_id, message_id, result)
    elif action == "x":
        state["pending"].pop(token, None)
        state.save()
        answer_callback(cq, "Отменено")
        edit(chat_id, message_id, "✖️ Продление отменено.")
    else:
        answer_callback(cq)


# ---------------------------------------------------------------------------
# Проверка сроков прокси
# ---------------------------------------------------------------------------

def check_expiry() -> None:
    """Предупреждает о прокси в работе (на них закреплены аккаунты), которые
    закончатся в ближайшие proxy_expiry_warn_hours или уже закончились.

    По каждому сроку — два предупреждения максимум: «скоро» и «закончился».
    После продления date_end другой — и перед новым окончанием предупредим снова.
    В одном сообщении – все истекающие прокси одного аккаунта Proxyline с
    возможностью выбрать адрес или продлить всю группу.
    """
    rows, errors = collect_rows(force=True)
    now, warn = datetime.now(), warn_delta()
    notified = state["expiry_notified"]
    due, new_keys, missing = defaultdict(list), defaultdict(list), []
    for r in rows:
        if not r["accounts"] or not r["api_key"] or r["api_key"] in errors:
            continue
        if r["entry"] is None:
            nkey = f"missing:{r['client']}:{r['key']}"
            if nkey not in notified:
                missing.append((r, nkey))
            continue
        if r["date_end"] is None or r["date_end"] - now > warn:
            continue
        stage = "expired" if r["date_end"] <= now else "soon"
        due[r["api_key"]].append(r)
        nkey = f"{r['key']}:{r['date_end_raw']}:{stage}"
        if nkey not in notified:
            new_keys[r["api_key"]].append(nkey)

    for api_key, nkeys in new_keys.items():
        group = sorted(due[api_key], key=lambda r: (r["date_end"], r["client"], r["key"]))
        expired = sum(1 for r in group if r["date_end"] <= now)
        head = "❌ <b>Прокси закончились</b>" if expired == len(group) else "⏰ <b>Прокси скоро закончатся</b>"
        lines = [head, ""]
        for r in group:
            lines.append(
                f"{icon_for(r, now, warn)} {esc(r['client'])} <code>{esc(r['key'])}</code> — "
                f"до {fmt_dt(r['date_end'])} ({fmt_left(r['date_end'], now)}), {r['accounts']} акк."
            )
        lines += ["", f"💰 Баланс Proxyline: <b>{fmt_money(safe_balance(api_key))}</b>"]
        price = state["price_per_day"].get(api_ref(api_key))
        if price:
            lines.append(f"≈ ${price * len(group) * 30:.2f} за продление всех на 30 дн.")
        token = make_pending(group, "истекающие")
        buttons = [
            [{"text": "Выбрать адрес", "callback_data": f"pick:{token}"}],
            [
                {"text": f"Все на {days} дней", "callback_data": f"quick:{token}:{days}"}
                for days in QUICK_RENEW_PERIODS
            ],
            [
                {"text": "Все на другой срок", "callback_data": f"sel:{token}"},
                {"text": "🌐 Все прокси", "callback_data": "list"},
            ],
        ]
        if send_alert_sync("\n".join(lines), buttons):
            for nkey in nkeys:
                notified[nkey] = now_iso()
            state.save()
            log.info("Предупреждение об окончании %s прокси отправлено", len(group))

    if missing:
        lines = ["❓ <b>Прокси в работе не найдены в Proxyline</b> — срок окончания не проверить:", ""]
        lines += [f"• {esc(r['client'])} <code>{esc(r['key'])}</code>, {r['accounts']} акк." for r, _ in missing]
        if send_alert_sync("\n".join(lines)):
            for _, nkey in missing:
                notified[nkey] = now_iso()
            state.save()


# ---------------------------------------------------------------------------
# Запуск
# ---------------------------------------------------------------------------

def acquire_lock() -> None:
    pid = _lock_pid(LOCK_PATH)
    if pid and pid != os.getpid() and _pid_alive(pid):
        raise SystemExit(f"control_bot.py уже запущен (PID {pid}).")
    LOCK_PATH.write_text(str(os.getpid()), encoding="utf-8")


def release_lock() -> None:
    try:
        if _lock_pid(LOCK_PATH) == os.getpid():
            LOCK_PATH.unlink()
    except OSError:
        pass


def main() -> None:
    global _token, state, health
    _token = load_bot_config().get("token") or ""
    if not _token:
        raise SystemExit(f"Нет token в {BOT_CONFIG_PATH.name} — бот управления не запущен.")
    acquire_lock()
    state = State()
    health = ProxyHealthMonitor()
    try:
        me = api("getMe")
        log.info("Бот управления @%s запущен", me.get("username"))
        api("setMyCommands", {"commands": [
            {"command": "proxies", "description": "Прокси: сроки и продление"},
            {"command": "checkproxies", "description": "Проверить связь прокси с Telegram"},
            {"command": "status", "description": "Статус send3 и autosenderNoPrem"},
            {"command": "backups", "description": "Проверка и восстановление резервных копий"},
            {"command": "balance", "description": "Баланс Proxyline"},
            {"command": "renew", "description": "Продлить прокси: /renew ip [ip ...]"},
            {"command": "help", "description": "Что умеет бот"},
        ]})
        prune_chats()
        if not read_json(BOT_CHATS_PATH):
            names, _ = _admins()
            log.warning(
                "Напиши боту @%s /start с аккаунта админа (%s) — пока никто не нажал, "
                "уведомлениям некуда приходить", me.get("username"), ", ".join("@" + n for n in sorted(names)),
            )

        next_check = next_autosender_check = 0.0
        while True:
            health.finish()
            if time.monotonic() >= next_autosender_check:
                next_autosender_check = time.monotonic() + AUTOSENDER_CHECK_INTERVAL
                try:
                    check_autosender()
                except OSError:
                    log.exception("Ошибка проверки или сохранения статуса autosenderNoPrem")
                try:
                    count = archive_unused_proxies(
                        [ROOT_DIR, *(folder for _, folder, _ in iter_clients())],
                        AUTOSENDER_DIR, ROOT_DIR / "no_premium_sessions" / "proxies.txt",
                    )
                    if count:
                        log.info("Перенесено свободных прокси в no_premium_sessions: %s", count)
                except (OSError, ValueError, TypeError, IndexError, AttributeError) as e:
                    log.warning("Не удалось перенести свободные прокси: %s", type(e).__name__)
            if time.monotonic() >= next_check:
                health.start()
                try:
                    check_expiry()
                except Exception:
                    log.exception("Ошибка проверки сроков прокси")
                try:
                    minutes = float(load_bot_config().get("proxy_check_interval_minutes", DEFAULT_CHECK_MINUTES))
                except (TypeError, ValueError):
                    minutes = DEFAULT_CHECK_MINUTES
                next_check = time.monotonic() + max(minutes, 5) * 60

            try:
                poll_timeout = 2 if health.job is not None else 25
                updates = api("getUpdates", {
                    "offset": state["offset"], "timeout": poll_timeout,
                    "allowed_updates": ["message", "callback_query"],
                }, timeout=40)
            except BotApiError as e:
                if "Conflict" in str(e):
                    log.error("Этого бота уже опрашивает другой процесс (%s) — жду 30 сек", e)
                    time.sleep(30)
                else:
                    log.warning("getUpdates: %s", e)
                    time.sleep(5)
                continue
            except Exception as e:
                log.warning("getUpdates: %s", e)
                time.sleep(5)
                continue

            for update in updates:
                previous_offset = state["offset"]
                state.data["offset"] = update["update_id"] + 1
                try:
                    state.save()
                except OSError:
                    state.data["offset"] = previous_offset
                    log.exception("Не удалось сохранить позицию обновлений Telegram. Повторю через 5 сек.")
                    time.sleep(5)
                    break
                try:
                    if "message" in update:
                        handle_message(update["message"])
                    elif "callback_query" in update:
                        handle_callback(update["callback_query"])
                except Exception:
                    log.exception("Ошибка обработки апдейта %s", update.get("update_id"))
    except KeyboardInterrupt:
        log.info("Бот управления остановлен")
    finally:
        health.executor.shutdown(wait=False, cancel_futures=True)
        release_lock()


if __name__ == "__main__":
    with process_lock(LOCK_PATH):
        main()
