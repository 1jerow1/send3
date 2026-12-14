"""Внутренние диалоги и работа с каналами одного клиента send3."""

import hashlib
import random
import re
from dataclasses import dataclass

from telethon.errors import InviteRequestSentError, UserAlreadyParticipantError
from telethon.tl.functions.channels import JoinChannelRequest
from telethon.tl.functions.messages import CheckChatInviteRequest, ImportChatInviteRequest, SendReactionRequest
from telethon.tl.types import Channel, ChatInviteAlready, ChatInvitePeek, PeerUser, ReactionEmoji


def _strings(items, key):
    if not isinstance(items, list) or not all(isinstance(s, str) and s.strip() for s in items):
        raise ValueError(f"{key} должен быть списком непустых строк")
    return [s.strip() for s in items]


def _channel(value):
    match = re.fullmatch(r"(?i)(?:https?://)?t\.me/(?:\+|joinchat/)([\w-]+)/?", value, re.ASCII)
    if match:
        return "+" + match[1]
    match = re.fullmatch(r"(?i)(?:(?:https?://)?t\.me/|@)?([a-z][a-z0-9_]{0,31})/?", value, re.ASCII)
    if not match:
        raise ValueError("channels должен содержать имена каналов или ссылки на каналы t.me")
    return "@" + match[1].lower()


@dataclass
class Settings:
    dialogs: list[list[str]]
    channels: list[str]
    join: bool
    read: bool
    reactions: list[str]

    @classmethod
    def parse(cls, raw):
        if not isinstance(raw, dict):
            raise ValueError("account_activity должен быть объектом")
        for key in ("join_channels", "read_channels"):
            if key in raw and not isinstance(raw[key], bool):
                raise ValueError(f"{key} должен быть true или false")
        dialogs = raw.get("dialogs", [])
        if not isinstance(dialogs, list):
            raise ValueError("dialogs должен быть списком диалогов")
        dialogs = [_strings(lines, "dialogs[]") for lines in dialogs]
        if any(len(lines) < 2 for lines in dialogs):
            raise ValueError("в каждом диалоге должно быть хотя бы две реплики")
        channels = _strings(raw.get("channels", []), "channels")
        reactions = _strings(raw.get("reactions", []), "reactions")
        return cls(dialogs, list(dict.fromkeys(map(_channel, channels))),
                   raw.get("join_channels", False), raw.get("read_channels", False), reactions)


def is_internal_message(activity, pool, sender_id, text):
    if not isinstance(activity, dict) or activity.get("enabled") is not True:
        return False
    dialogs = activity.get("dialogs")
    if not dialogs or not isinstance(dialogs, list):
        return False
    if not any(getattr(entry.get("me"), "id", None) == sender_id for entry in pool.values()):
        return False
    return any(isinstance(line, str) and line.strip() == text
               for lines in dialogs if isinstance(lines, list) for line in lines)


def _script_key(lines):
    return hashlib.sha256("\0".join(lines).encode()).hexdigest()


def plan_dialogs(state, accounts, dialogs, today):
    """Пары по Telegram ID, без повтора аккаунта за день. Тексты остаются в конфиге."""
    if not dialogs:
        return {}
    if state.get("date") != today:
        state.update(date=today, pairs=[])
    pairs = state["pairs"]
    used = {uid for pair in pairs for uid in pair["ids"]}
    free = [uid for uid in accounts if uid not in used]
    random.shuffle(free)
    # Аккаунт без username может начать диалог с тем, у кого username есть.
    free.sort(key=lambda uid: bool(accounts[uid]["me"].username))
    scripts = {_script_key(lines): lines for lines in dialogs}
    while len(free) >= 2:
        pairs.append({"ids": [free.pop(0), free.pop()], "script": random.choice(list(scripts)), "step": 0})

    turns = {}
    for pair in pairs:
        a, b = pair["ids"]
        step = pair["step"]
        lines = scripts.get(pair["script"])
        if a not in accounts or b not in accounts or not lines or step >= len(lines) or pair.get("pending"):
            continue
        sender, target = (a, b) if step % 2 == 0 else (b, a)
        turns[sender] = (pair, accounts[target]["me"], lines[step])
    return turns


async def send_line(client, turn, save):
    pair, target, text = turn
    # access_hash одного аккаунта нельзя использовать от имени другого.
    try:
        peer = await client.get_input_entity(PeerUser(target.id))
    except ValueError:
        if not target.username:
            raise ValueError("у собеседника нет username и он ещё не известен отправителю")
        peer = await client.get_input_entity("@" + target.username)
    if getattr(peer, "user_id", None) != target.id:
        raise ValueError("Telegram ID собеседника не совпадает с аккаунтом в пуле")
    # Если процесс прервётся во время отправки, не повторяем спорную реплику.
    pair["pending"] = True
    save()
    await client.send_message(peer, text, parse_mode=None, link_preview=False)
    pair["step"] += 1
    del pair["pending"]
    save()


async def _resolve_channel(client, name, join, state, stats):
    private = name.startswith("+")
    key = hashlib.sha256(name.encode()).hexdigest()
    memberships = state.setdefault("memberships", {})
    if private:
        invite = await client(CheckChatInviteRequest(name[1:]))
        channel = invite.chat if isinstance(invite, ChatInviteAlready) else None
        if channel is None:
            preview = invite.chat if isinstance(invite, ChatInvitePeek) else invite
            if not getattr(preview, "broadcast", False) or getattr(invite, "subscription_pricing", None):
                return None
    else:
        channel = await client.get_entity(name)
    if channel is not None and (not isinstance(channel, Channel) or not channel.broadcast):
        raise ValueError("ожидался канал, получена группа или пользователь")
    if channel is not None and not channel.left:
        memberships[key] = "joined"
        return channel
    if not join:
        return None

    # Не вступаем повторно после ручного выхода и не дублируем заявки.
    if key in memberships:
        return None
    try:
        await client(ImportChatInviteRequest(name[1:]) if private else JoinChannelRequest(channel))
    except InviteRequestSentError:
        memberships[key] = "requested"
        stats["requests"] += 1
        return None
    except UserAlreadyParticipantError:
        pass
    else:
        stats["joined"] += 1
    memberships[key] = "joined"
    if private:
        invite = await client(CheckChatInviteRequest(name[1:]))
        if not isinstance(invite, ChatInviteAlready) or not getattr(invite.chat, "broadcast", False):
            return None
        channel = invite.chat
    return channel


async def visit_channel(client, settings, state, stats):
    """За цикл проверяем один канал по очереди, даже если предыдущий недоступен."""
    index = state.get("next", 0) % len(settings.channels)
    state["next"] = (index + 1) % len(settings.channels)
    channel = await _resolve_channel(client, settings.channels[index], settings.join, state, stats)
    if channel is None or not (settings.read or settings.reactions):
        return
    posts = await client.get_messages(channel, limit=10)
    post = next((p for p in posts if getattr(p, "post", False) and not p.action), None)
    if post is None:
        return
    history = state.setdefault("posts", {}).setdefault(str(channel.id), {})
    if settings.read and post.id > history.get("read", 0):
        await client.send_read_acknowledge(channel, max_id=post.id)
        history["read"] = post.id
        stats["read"] += 1
    if not settings.reactions or post.id <= history.get("reacted", 0):
        return
    # Уже выбранную вручную реакцию не заменяем. У первой chosen_order == 0.
    if not any(r.chosen_order is not None for r in getattr(post.reactions, "results", [])):
        await client(SendReactionRequest(
            peer=channel, msg_id=post.id, reaction=[ReactionEmoji(random.choice(settings.reactions))],
        ))
        stats["reactions"] += 1
    history["reacted"] = post.id
