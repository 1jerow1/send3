"""Прямые приглашения в группы Telegram. Отдельная история для каждой группы."""

import re
from collections import Counter, deque
from datetime import datetime

from telethon import errors, utils
from telethon.tl.functions.channels import InviteToChannelRequest
from telethon.tl.functions.messages import AddChatUserRequest
from telethon.tl.types import Channel, Chat, User


def target(cfg):
    mode = cfg.get("mode", "message")
    if mode == "message":
        return None
    if mode != "invite":
        raise ValueError("В config.json допустимы только mode=message или mode=invite")
    group = str(cfg.get("invite_group") or "").strip().rstrip("/")
    limit = cfg.get("invite_limit_per_day", 5)
    if type(limit) is not int or limit < 1:
        raise ValueError("invite_limit_per_day должен быть положительным целым числом")
    if re.fullmatch(r"-[1-9][0-9]*", group):
        return int(group)
    username, private = utils.parse_username(group)
    if not username or (private and not re.fullmatch(r"[a-zA-Z0-9_-]+", username)):
        raise ValueError("Укажите invite_group – @имя группы, ссылку t.me или отрицательный ID")
    return "https://t.me/+" + username if private else "@" + username


async def resolve_group(client, target):
    # get_entity проверяет приватную ссылку без автоматического вступления.
    group = await client.get_entity(target)
    if isinstance(group, Chat):
        if group.deactivated or group.migrated_to:
            raise ValueError("Группа закрыта или преобразована в супергруппу")
    elif not isinstance(group, Channel) or not group.megagroup or group.broadcast:
        raise ValueError("invite_group должен указывать на группу или супергруппу")
    if group.left:
        raise ValueError("Аккаунт не состоит в группе")
    return group


def today_counts(history):
    today = datetime.now().date().isoformat()
    return Counter(row["status"] for row in history.values() if row["at"].startswith(today))


class Queue:
    """Общая очередь одного цикла. Все изменения истории синхронны между await."""

    def __init__(self, names, history, save):
        self.names = names
        self.history = history
        self.save = save
        self.prefix = None
        self.pending = deque()
        self.user_ids = set()
        today = datetime.now().date().isoformat()
        self.used = Counter(row["account"] for row in history.values() if row["at"].startswith(today))

    def select_group(self, group):
        prefix = f"{utils.get_peer_id(group)}:"
        if self.prefix is None:
            self.prefix = prefix
            self.pending.extend(name for name in self.names if prefix + name.lower() not in self.history)
            self.user_ids.update(row["user_id"] for key, row in self.history.items() if key.startswith(prefix))
        elif self.prefix != prefix:
            raise ValueError("Аккаунты определили разные группы")

    async def process(self, client, group, name, account):
        key = self.prefix + name.lower()
        user_id = None

        def record(status):
            self.history[key] = {
                "account": account, "at": datetime.now().isoformat(timespec="seconds"),
                "user_id": user_id, "status": status,
            }
            self.save(self.history)
            return status

        if not utils.parse_username(name)[0]:
            return record("invalid")
        try:
            user = await client.get_entity(name)
        except (ValueError, errors.UsernameInvalidError, errors.UsernameNotOccupiedError):
            return record("invalid")
        if not isinstance(user, User) or user.deleted or user.bot or user.is_self:
            return record("invalid")
        user_id = user.id
        if user_id in self.user_ids:
            # Дубль не должен закрыть повтор основной записи после отказа по правам.
            user_id = None
            return record("duplicate")
        self.user_ids.add(user_id)
        try:
            permissions = await client.get_permissions(group, user)
        except errors.UserNotParticipantError:
            pass
        else:
            if permissions.is_banned:
                return record("restricted")
            if not permissions.has_left:
                return record("already_member")

        request = (AddChatUserRequest(group.id, user, fwd_limit=0) if isinstance(group, Chat)
                   else InviteToChannelRequest(group, [user]))
        # При обрыве связи или перезапуске не повторяем запрос с неизвестным результатом.
        record("unknown")
        try:
            result = await client(request)
        except errors.UserAlreadyParticipantError:
            return record("already_member")
        except (errors.UserPrivacyRestrictedError, errors.UserNotMutualContactError,
                errors.UserChannelsTooMuchError, errors.UserKickedError,
                errors.InputUserDeactivatedError) as exc:
            return record(type(exc).__name__)
        except (errors.FloodWaitError, errors.PeerFloodError, errors.ChatAdminRequiredError,
                errors.ChatWriteForbiddenError, errors.ChannelPrivateError, errors.UsersTooMuchError):
            # Telegram явно отклонил запрос из-за аккаунта или группы.
            del self.history[key]
            self.save(self.history)
            raise
        if getattr(result, "missing_invitees", None):
            return record("missing_invitee")
        return record("invited")
