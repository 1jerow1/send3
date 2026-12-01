"""
Важные уведомления владельцу — в Telegram-бота управления (см. control_bot.py).

Настройки бота общие для всех клиентов — send3/control_bot.json:
    {"token": "<токен от @BotFather>", "admin_usernames": ["alegator228"], ...}

Telegram не даёт боту написать человеку первым, поэтому уведомления получают
только админы, которые хоть раз нажали боту /start: их chat_id control_bot.py
складывает в control_bot_chats.json. Отсюда (broadcast.py, run_all.py)
уведомления уходят напрямую через Bot API — процесс control_bot.py для этого
не нужен, он нужен только чтобы отвечать на команды и кнопки.

Текст — HTML (parse_mode=HTML): всё, что подставляется извне, экранировать esc().
"""

import asyncio
import html
import json
import logging
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent
BOT_CONFIG_PATH = ROOT_DIR / "control_bot.json"
# {"<user_id>": {"chat_id": ..., "username": ...}} — админы, нажавшие /start.
BOT_CHATS_PATH = ROOT_DIR / "control_bot_chats.json"
DEFAULT_ADMIN_USERNAMES = ["alegator228"]
TELEGRAM_LIMIT = 4096

log = logging.getLogger("bot_alerts")
_warned_no_chats = False


def esc(value) -> str:
    return html.escape(str(value), quote=False)


def read_json(path: Path) -> dict:
    try:
        data = json.loads(path.read_text(encoding="utf-8") or "{}")
    except (OSError, json.JSONDecodeError):
        return {}
    return data if isinstance(data, dict) else {}


def write_json(path: Path, data: dict) -> None:
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    # В Windows открытый другим процессом файл может временно мешать замене.
    for delay in (0.05, 0.1, 0.2, 0.4):
        try:
            tmp.replace(path)
            return
        except OSError as e:
            if getattr(e, "winerror", None) not in (5, 32, 33):
                raise
        time.sleep(delay)
    tmp.replace(path)


def load_bot_config() -> dict:
    return read_json(BOT_CONFIG_PATH)


def bot_token() -> str | None:
    return load_bot_config().get("token") or None


def admin_chat_ids() -> list:
    return [
        int(v["chat_id"]) for v in read_json(BOT_CHATS_PATH).values()
        if isinstance(v, dict) and v.get("chat_id")
    ]


class BotApiError(Exception):
    pass


class BotApiTransientError(BotApiError):
    pass


def bot_api(token: str, method: str, params: dict | None = None, timeout: float = 30):
    """Вызов Bot API. Ошибку Telegram бросает как BotApiError — без токена в тексте."""
    request = urllib.request.Request(
        f"https://api.telegram.org/bot{token}/{method}",
        data=json.dumps(params or {}, ensure_ascii=False).encode("utf-8"),
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as resp:
            body = json.load(resp)
    except urllib.error.HTTPError as e:
        error_type = BotApiTransientError if 500 <= e.code < 600 else BotApiError
        with e:
            try:
                description = json.load(e).get("description")
            except (OSError, ValueError, AttributeError):
                description = None
        description = description or f"HTTP {e.code}"
        raise error_type(f"{method}: {description}") from None
    except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
        raise BotApiTransientError(f"{method}: нет связи с Telegram ({getattr(e, 'reason', e)})") from None
    if not body.get("ok"):
        raise BotApiError(f"{method}: {body.get('description') or body}")
    return body["result"]


def fit(text: str, limit: int = TELEGRAM_LIMIT) -> str:
    """Обрезает текст под лимит Telegram по границе строки (теги у нас в пределах строки)."""
    if len(text) <= limit:
        return text
    cut = text[: limit - 20].rsplit("\n", 1)[0]
    return cut + "\n… (обрезано)"


def send_alert_sync(text: str, buttons: list | None = None) -> bool:
    """Шлёт уведомление всем админам бота. True — дошло хотя бы до одного.
    Бот не настроен / никто не нажал /start / нет связи — False, без исключений."""
    global _warned_no_chats
    token = bot_token()
    if not token:
        return False
    chats = admin_chat_ids()
    if not chats:
        if not _warned_no_chats:
            log.warning(
                "Бот управления: никто из админов ещё не нажал ему /start — уведомления "
                "некуда доставить (первое: %s)", text.splitlines()[0] if text else "",
            )
            _warned_no_chats = True
        return False
    payload = {"text": fit(text), "parse_mode": "HTML", "disable_web_page_preview": True}
    if buttons:
        payload["reply_markup"] = {"inline_keyboard": buttons}
    delivered = False
    for chat_id in chats:
        try:
            bot_api(token, "sendMessage", {**payload, "chat_id": chat_id}, timeout=20)
            delivered = True
        except Exception as e:
            log.error("Бот управления: не удалось отправить уведомление в чат %s: %s", chat_id, e)
    return delivered


async def send_alert(text: str, buttons: list | None = None) -> bool:
    return await asyncio.to_thread(send_alert_sync, text, buttons)
