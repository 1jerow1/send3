"""Check the Telegram transport without opening an authenticated session."""

import asyncio
import ipaddress
import logging
import secrets
import sqlite3
from collections import defaultdict
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path

from telethon.client.telegrambaseclient import DEFAULT_DC_ID, DEFAULT_IPV4_IP, DEFAULT_PORT
from telethon.network.connection import ConnectionTcpFull
from telethon.network.mtprotoplainsender import MTProtoPlainSender
from telethon.tl.functions import ReqPqMultiRequest
from telethon.tl.types import ResPQ

from proxies import ProxyPins, account_key, client_kwargs_for_proxy, load_proxies, proxy_key

DEFAULT_DC = (DEFAULT_IPV4_IP, DEFAULT_PORT, DEFAULT_DC_ID)
log = logging.getLogger(__name__)
transport_log = logging.getLogger(f"{__name__}.transport")
transport_log.setLevel(logging.CRITICAL + 1)


@dataclass(frozen=True)
class ProxyHealth:
    client: str
    endpoint: str
    protocol: str
    errors: tuple[str, ...]

    @property
    def key(self) -> str:
        return f"{self.client}/{self.protocol}/{self.endpoint}"


def session_destinations(directory: Path, pins: dict) -> dict:
    destinations = defaultdict(set)
    for path in (directory / "sessions").glob("*.session"):
        if path.name.startswith("_tmp_"):
            continue
        pin = pins.get(account_key(path.name))
        if not pin:
            continue
        try:
            uri = path.resolve().as_uri() + "?mode=ro"
            with closing(sqlite3.connect(uri, uri=True, timeout=0.25)) as db:
                dc = db.execute("SELECT server_address, port, dc_id FROM sessions LIMIT 1").fetchone()
            if dc and all(dc) and ipaddress.ip_address(dc[0]).is_global:
                destinations[pin["proxy"]].add(dc)
        except (sqlite3.Error, OSError, ValueError):
            log.debug("Не удалось прочитать адрес Telegram для проверки прокси %s", pin["proxy"])
    return destinations


async def probe(proxy: dict, dc: tuple, limit: asyncio.Semaphore) -> str | None:
    options = client_kwargs_for_proxy(proxy)
    transport = options.pop("connection", ConnectionTcpFull)
    loggers = defaultdict(lambda: transport_log)
    error = None
    for timeout in (6, 10):
        async with limit:
            connection = transport(*dc, loggers=loggers, **options)
            connected = False
            try:
                async with asyncio.timeout(timeout):
                    await connection.connect(timeout=timeout - 1)
                    connected = True
                    nonce = int.from_bytes(secrets.token_bytes(16), "little", signed=True)
                    reply = await MTProtoPlainSender(connection, loggers=loggers).send(ReqPqMultiRequest(nonce))
                    if isinstance(reply, ResPQ) and reply.nonce == nonce:
                        return None
            except Exception:
                pass
            finally:
                try:
                    await asyncio.wait_for(connection.disconnect(), timeout=1)
                except (OSError, asyncio.TimeoutError):
                    pass
            error = "нет ответа Telegram" if connected else "не удалось подключиться к прокси"
    return error


async def check_proxies(clients: list) -> tuple[list[ProxyHealth], list[str]]:
    rows, skipped = [], []
    tasks = {}
    limit = asyncio.Semaphore(12)
    for name, directory, cfg in clients:
        try:
            proxies = load_proxies(directory / "proxies.txt", cfg.get("default_proxy_type", "socks5"))
            pins = ProxyPins(directory / "proxy_assignments.json", proxies)._read()
        except (OSError, ValueError, IndexError):
            skipped.append(name)
            continue
        if not proxies:
            continue
        destinations = session_destinations(directory, pins)
        for proxy in {proxy_key(p): p for p in proxies}.values():
            endpoint = proxy_key(proxy)
            signature = tuple(sorted(proxy.items()))
            checks = []
            for dc in sorted(destinations.get(endpoint) or {DEFAULT_DC}):
                lookup = signature, dc
                if lookup not in tasks:
                    tasks[lookup] = asyncio.create_task(probe(proxy, dc, limit))
                checks.append((dc[2], tasks[lookup]))
            rows.append((name, endpoint, proxy["type"], checks))
    results = []
    for name, endpoint, protocol, checks in rows:
        errors = []
        for dc_id, task in checks:
            error = await task
            if error:
                errors.append(f"DC {dc_id} – {error}")
        results.append(ProxyHealth(name, endpoint, protocol, tuple(errors)))
    return results, skipped
