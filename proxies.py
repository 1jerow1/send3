import json
import logging
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from contextlib import contextmanager
from datetime import date, datetime
from pathlib import Path

import socks
from telethon import connection

from bot_alerts import write_json

log = logging.getLogger("proxies")

SOCKS_TYPES = {
    "socks5": socks.SOCKS5,
    "socks4": socks.SOCKS4,
    "http": socks.HTTP,
}
EMPTY_ARCHIVED_POOL = "# send3: свободные прокси перенесены в no_premium_sessions/proxies.txt"


def parse_proxy_line(raw_line: str, default_type: str = "socks5") -> dict | None:
    line = raw_line.strip()
    if not line or line.startswith("#"):
        return None
    parts = line.split(":")
    first = parts[0].lower()
    if first == "mtproto":
        _, addr, port, secret = parts
        return {"type": "mtproto", "addr": addr, "port": int(port), "secret": secret}
    if first in SOCKS_TYPES:
        proxy_type, parts = first, parts[1:]
    else:
        proxy_type = default_type
    return {
        "type": proxy_type, "addr": parts[0], "port": int(parts[1]),
        "username": parts[2] if len(parts) > 2 and parts[2] else None,
        "password": parts[3] if len(parts) > 3 and parts[3] else None,
    }


def load_proxies(path: Path, default_type: str = "socks5") -> list:
    if not path.exists():
        return []
    if default_type not in SOCKS_TYPES:
        raise ValueError(f"Неизвестный default_proxy_type в конфиге: {default_type}")
    return [proxy for line in path.read_text(encoding="utf-8").splitlines()
            if (proxy := parse_proxy_line(line, default_type)) is not None]


def client_kwargs_for_proxy(proxy: dict | None) -> dict:
    if proxy is None:
        return {}

    if proxy["type"] == "mtproto":
        return {
            "connection": connection.ConnectionTcpMTProxyRandomizedIntermediate,
            "proxy": (proxy["addr"], proxy["port"], proxy["secret"]),
        }

    return {
        "proxy": (
            SOCKS_TYPES[proxy["type"]],
            proxy["addr"],
            proxy["port"],
            True,
            proxy["username"],
            proxy["password"],
        ),
    }


# ---------------------------------------------------------------------------
# Постоянное закрепление прокси за аккаунтом (proxy_assignments.json)
# ---------------------------------------------------------------------------
#
# Одним файлом закреплений пользуются и broadcast.py, и скрипты из
# tdataToSession/ — чтобы аккаунт с самой конвертации tdata и до рассылки
# выходил в Telegram с одного и того же IP.
#
# Формат файла:
#   {"380981503370": {"proxy": "1.2.3.4:5678", "seen": "2026-10-30", "user_id": 123}}
#
# Ключ — имя .session-файла без расширения (номер телефона), а не полный путь:
# сессия переезжает между папками (tdataToSession/sessions -> working ->
# send3/sessions), а закрепление должно ехать вместе с ней.
# "seen" — последний день, когда аккаунт был в работе у любого из скриптов
# (только для справки, по нему ничего не снимается).
# "user_id" — заполняется tdata_to_session.py: номер телефона до подключения
# неизвестен, а UserId читается из tdata локально.

# Значение для аккаунтов, которым не хватило прокси под лимитом
# max_accounts_per_proxy. Специально НЕ None: None означает «прокси вообще не
# настроены, соединяемся напрямую» — это осознанный режим. А нехватка прокси при
# том, что они есть и явно используются, не должна тихо скатываться в подключение
# без прокси (это хуже — реальный IP вместо простого «подожди, мне не хватило
# прокси»), поэтому такой аккаунт просто не подключается.
PROXY_CAPACITY_EXCEEDED = object()


def proxy_str(proxy: dict | None) -> str | None:
    return f"{proxy['type']} {proxy['addr']}:{proxy['port']}" if proxy else None


def proxy_key(proxy: dict) -> str:
    """Идентификатор прокси для закрепления — только адрес и порт.

    Логин/пароль в ключ не входят: если у прокси сменится только пароль, а IP
    останется прежним, закрепление слетать не должно.
    """
    return f"{proxy['addr']}:{proxy['port']}"


def account_key(session_name) -> str:
    """Ключ аккаунта в proxy_assignments.json — имя сессии без пути и .session."""
    name = re.split(r"[\\/]", str(session_name))[-1]
    return name[: -len(".session")] if name.endswith(".session") else name


@contextmanager
def _file_lock(path: Path, timeout: float = 15.0, stale_after: float = 60.0):
    """Межпроцессная блокировка через lock-файл: broadcast.py и скрипты
    tdataToSession могут работать одновременно и писать один и тот же файл."""
    lock = path.with_name(path.name + ".lock")
    deadline = time.monotonic() + timeout
    while True:
        try:
            fd = os.open(str(lock), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            break
        except FileExistsError:
            try:
                if time.time() - lock.stat().st_mtime > stale_after:
                    lock.unlink(missing_ok=True)  # хозяин упал, не сняв блокировку
                    continue
            except FileNotFoundError:
                continue
            if time.monotonic() > deadline:
                raise TimeoutError(f"Не удалось захватить {lock.name} за {timeout} сек")
            time.sleep(0.1)
    try:
        yield
    finally:
        os.close(fd)
        lock.unlink(missing_ok=True)


class ProxyPins:
    """Закрепляет за каждым аккаунтом постоянный прокси.

    Раньше прокси выбирался random.choice() на каждом подключении, поэтому один и
    тот же аккаунт выходил с нового IP (часто другой страны) — для Telegram это
    явный признак автоматизации. Теперь выбранный прокси сохраняется в
    proxy_assignments.json и больше не меняется.

    max_per_proxy ограничивает, сколько аккаунтов можно посадить на один прокси
    (config: max_accounts_per_proxy) — иначе десятки разных Telegram-аккаунтов с
    одного IP сами по себе читаются антифродом как ферма. None снимает лимит.

    Закрепление аккаунта, которого сейчас нет среди обрабатываемых, по времени
    не снимается — чтобы broadcast.py не снимал закрепления с аккаунтов, которые
    ещё лежат в tdataToSession/ и не перенесены в sessions/. Такие закрепления
    занимают место на прокси, пока их не снимет release() (аккаунт мёртв) или
    пока их не вытеснят аккаунты, которые сейчас в работе.

    proxy_assignments.json можно править руками: чтобы посадить аккаунт на
    конкретный прокси — впишите ему "ip:port" из proxies.txt; чтобы раздать все
    прокси заново равномерно — удалите файл.
    """

    def __init__(self, path: Path, proxies: list, max_per_proxy: int | None = 1,
                 proxies_file_name: str = "proxies.txt", *, proxies_path: Path | None = None,
                 default_type: str = "socks5"):
        self.path = path
        self.proxies = proxies
        self.by_key = {proxy_key(p): p for p in proxies}
        self.max_per_proxy = max_per_proxy
        self.proxies_file_name = proxies_file_name
        self.proxies_path = proxies_path
        self.default_type = default_type

    # --- файл ---------------------------------------------------------------

    def _read(self) -> dict:
        if not self.path.exists():
            return {}
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8") or "{}")
        except json.JSONDecodeError:
            return {}
        today = date.today().isoformat()
        pins = {}
        for name, value in raw.items():
            # Старый формат broadcast.py: {"<полный путь к сессии>": "ip:port"}.
            if isinstance(value, str):
                value = {"proxy": value, "seen": today}
            if isinstance(value, dict) and value.get("proxy"):
                pins[account_key(name)] = value
        return pins

    def _write(self, pins: dict) -> None:
        write_json(self.path, pins)

    @contextmanager
    def _edit(self):
        with _file_lock(self.path):
            pins = self._read()
            original = json.dumps(pins, sort_keys=True)
            yield pins
            if json.dumps(pins, sort_keys=True) != original:
                self._write(pins)

    # --- операции -----------------------------------------------------------

    def assign(self, session_names: list) -> dict:
        """Возвращает {session_name: proxy | None | PROXY_CAPACITY_EXCEEDED}.

        Новому аккаунту выдаётся наименее загруженный прокси, у которого ещё есть
        свободное место. Закрепление пересматривается, только если прокси пропал
        из proxies.txt или прежнее закрепление больше не укладывается в
        max_per_proxy (лимит понизили, или прокси стало меньше) — тогда аккаунт
        уходит в общий пул на переназначение вместе с новыми. Кому места не
        хватило вообще — получает PROXY_CAPACITY_EXCEEDED.
        """
        if self.proxies_path is None and not self.by_key:
            return {name: None for name in session_names}

        today = date.today().isoformat()
        present = {account_key(n) for n in session_names}

        with self._edit() as pins:
            by_key = self.by_key
            if self.proxies_path is not None:
                # Список и закрепления читаются под той же блокировкой, что и при переносе.
                by_key = {proxy_key(p): p for p in load_proxies(self.proxies_path, self.default_type)}
            if not by_key:
                archived_pool = self.proxies_path is not None and self.proxies_path.is_file() and (
                    EMPTY_ARCHIVED_POOL in self.proxies_path.read_text(encoding="utf-8").splitlines()
                )
                unavailable = PROXY_CAPACITY_EXCEEDED if archived_pool else None
                return {name: unavailable for name in session_names}
            load = {k: 0 for k in by_key}

            def has_room(key: str) -> bool:
                return self.max_per_proxy is None or load[key] < self.max_per_proxy

            # Сначала подтверждаем закрепления аккаунтов, которые сейчас в работе,
            # затем — отсутствующих; что не влезло под лимит или указывает на
            # пропавший прокси — снимаем.
            ordered = sorted(pins, key=lambda n: (n not in present, n))
            for name in ordered:
                pin = pins[name]
                key = pin["proxy"]
                if key not in by_key or not has_room(key):
                    del pins[name]
                    continue
                load[key] += 1
                if name in present:
                    pin["seen"] = today

            overflow = []
            for name in sorted(present):
                if name in pins:
                    continue
                candidates = [k for k in by_key if has_room(k)]
                if not candidates:
                    overflow.append(name)
                    continue
                key = min(candidates, key=lambda k: (load[k], k))
                pins[name] = {"proxy": key, "seen": today}
                load[key] += 1
                log.info("[%s] Закреплён постоянный прокси %s", name, key)

            if overflow:
                names = ", ".join(overflow[:10])
                if len(overflow) > 10:
                    names += f" и ещё {len(overflow) - 10}"
                log.warning(
                    "Не хватает прокси: %s из %s аккаунтов без прокси при лимите %s акк./прокси "
                    "(%s прокси всего) — не подключаю их: %s. Добавь ещё прокси в %s.",
                    len(overflow), len(present), self.max_per_proxy, len(by_key), names,
                    self.proxies_file_name,
                )

            return {
                n: by_key[pins[account_key(n)]["proxy"]] if account_key(n) in pins
                else PROXY_CAPACITY_EXCEEDED
                for n in session_names
            }

    def release(self, session_names: list) -> None:
        """Снимает закрепления — освобождает место на прокси (аккаунт мёртв)."""
        keys = {account_key(n) for n in session_names}
        with self._edit() as pins:
            for key in keys:
                pins.pop(key, None)

    def find_by_user_id(self, user_id: int) -> str | None:
        with _file_lock(self.path):
            pins = self._read()
        for name, pin in pins.items():
            if pin.get("user_id") == user_id:
                return name
        return None

    def rename(self, old_name: str, new_name: str, user_id: int | None = None) -> bool:
        """Переносит закрепление со временного ключа на настоящее имя сессии.

        Если у new_name уже есть своё закрепление — оно главнее (аккаунт уже
        работал через тот прокси), временное просто снимается. Возвращает True,
        если прокси new_name совпадает с прокси old_name.
        """
        old_key, new_key = account_key(old_name), account_key(new_name)
        with self._edit() as pins:
            old = pins.pop(old_key, None)
            if new_key in pins:
                pin = pins[new_key]
            elif old is not None:
                pin = pins[new_key] = old
            else:
                return False
            if user_id is not None:
                pin["user_id"] = user_id
            return old is None or pin["proxy"] == old["proxy"]


# ---------------------------------------------------------------------------
# Срок действия прокси в Proxyline (https://panel.proxyline.net/)
# ---------------------------------------------------------------------------

PROXYLINE_API_BASE = "https://panel.proxyline.net/api/"
PROXYLINE_API_URL = PROXYLINE_API_BASE + "proxies/"
PROXYLINE_PANEL_URL = "https://panel.proxyline.net/"
# Сроки, на которые Proxyline продлевает прокси (дней).
PROXYLINE_RENEW_PERIODS = (5, 10, 20, 30, 60, 90, 120, 150, 180, 210, 240, 270, 300, 330, 360)


class ProxylineError(Exception):
    """Proxyline ответил ошибкой — текст уже человекочитаемый (без api_key)."""


def _describe_proxyline_error(code: int, raw: bytes) -> str:
    text = raw.decode("utf-8", "replace").strip()
    try:
        data = json.loads(text)
    except ValueError:
        if "<html" in text[:500].lower():
            return f"HTTP {code} — сайт Proxyline отклонил запрос"
        return f"HTTP {code}: {text[:300]}"
    if isinstance(data, dict):
        parts = []
        for key, value in data.items():
            value = "; ".join(map(str, value)) if isinstance(value, list) else str(value)
            parts.append(value if key in ("detail", "non_field_errors", "error", "message") else f"{key}: {value}")
        return f"HTTP {code}: " + " | ".join(parts)
    return f"HTTP {code}: {data}"


def proxyline_call(path: str, api_key: str, *, form: dict | None = None, timeout: float = 30):
    """GET (или POST с form — поля-списки уходят повторяющимися ключами) к API
    Proxyline. Блокирующий HTTP — из asyncio вызывать через asyncio.to_thread."""
    url = PROXYLINE_API_BASE + path + "/?" + urllib.parse.urlencode({"api_key": api_key})
    data = urllib.parse.urlencode(form, doseq=True).encode() if form is not None else None
    request = urllib.request.Request(url, data=data, method="POST" if data is not None else "GET", headers={
        "User-Agent": "Mozilla/5.0",
        "Content-Type": "application/x-www-form-urlencoded",
    })
    try:
        with urllib.request.urlopen(request, timeout=timeout) as resp:
            raw = resp.read()
    except urllib.error.HTTPError as e:
        raise ProxylineError(_describe_proxyline_error(e.code, e.read())) from None
    return json.loads(raw) if raw.strip() else {}


def fetch_proxyline_balance(api_key: str) -> float | None:
    data = proxyline_call("balance", api_key)
    try:
        return float(data.get("balance"))
    except (AttributeError, TypeError, ValueError):
        return None


def renew_proxyline_proxies(api_key: str, proxy_ids: list, period: int):
    """Продлевает прокси (id из списка Proxyline) на period дней. Деньги
    списываются с баланса Proxyline. Ошибку (мало денег и т.п.) — ProxylineError."""
    if period not in PROXYLINE_RENEW_PERIODS:
        raise ValueError(f"Proxyline не продлевает на {period} дн.")
    if not proxy_ids:
        raise ValueError("Не выбрано ни одного прокси")
    return proxyline_call("renew", api_key, form={"proxies": [int(i) for i in proxy_ids], "period": period})


def fetch_proxyline_proxies(api_key: str) -> list:
    """Все прокси аккаунта Proxyline (с проходом по страницам ответа).
    Блокирующий HTTP — из asyncio вызывать через asyncio.to_thread."""
    url = PROXYLINE_API_URL + "?" + urllib.parse.urlencode({"api_key": api_key, "limit": 2000})
    entries = []
    while url:
        request = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(request, timeout=30) as resp:
            data = json.load(resp)
        if isinstance(data, list):
            entries.extend(data)
            break
        entries.extend(data.get("results") or [])
        url = data.get("next")
    return entries


def parse_proxyline_date(value) -> datetime | None:
    """date_end из Proxyline -> naive datetime в локальном времени (или None)."""
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is not None:
        dt = dt.astimezone().replace(tzinfo=None)
    return dt


def find_proxyline_entry(proxy: dict, entries: list) -> dict | None:
    """Ищет прокси из proxies.txt среди прокси Proxyline: по IP, а если записей
    с этим IP несколько — по порту (http/socks5); из оставшихся берётся та, что
    заканчивается позже всех (продлённая)."""
    same_ip = [e for e in entries if str(e.get("ip")) == proxy["addr"]]

    def ports(e: dict) -> set:
        result = set()
        for key in ("port_http", "port_socks5", "port"):
            try:
                result.add(int(e.get(key)))
            except (TypeError, ValueError):
                pass
        return result

    same_port = [e for e in same_ip if proxy["port"] in ports(e)]
    candidates = same_port or same_ip
    if not candidates:
        return None
    return max(candidates, key=lambda e: parse_proxyline_date(e.get("date_end")) or datetime.min)
