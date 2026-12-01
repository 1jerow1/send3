"""
Прокси для скриптов tdataToSession — по тем же правилам, что и в broadcast.py.

Берутся из папки клиента (send3/clients/<имя>/ при --client <имя>,
иначе прямо из send3):
    proxies.txt               - список прокси (тот же формат, что в broadcast.py)
    config.json               - default_proxy_type, max_accounts_per_proxy
    proxy_assignments.json    - общий с broadcast.py файл закреплений аккаунт -> прокси

Правило:
    - каждый аккаунт навсегда закрепляется за одним прокси, и этот же прокси
      потом использует broadcast.py — аккаунт всю жизнь выходит с одного IP;
    - на один прокси не больше max_accounts_per_proxy аккаунтов;
    - если прокси в proxies.txt есть, но места под лимитом не хватило — аккаунт
      пропускается, а НЕ подключается напрямую с реального IP;
    - пустой или отсутствующий proxies.txt разрешает прямое подключение. Если список
      опустел после автоматического переноса прокси, новые сессии ждут пополнения.
"""

import json
import logging
import sys
from pathlib import Path

SEND3_DIR = Path(__file__).resolve().parent.parent
if str(SEND3_DIR) not in sys.path:
    sys.path.insert(0, str(SEND3_DIR))

from clients import client_dir  # noqa: E402
from proxies import (  # noqa: E402
    PROXY_CAPACITY_EXCEEDED,
    ProxyPins,
    client_kwargs_for_proxy,
    load_proxies,
    proxy_str,
)

__all__ = ["PROXY_CAPACITY_EXCEEDED", "client_dir", "client_kwargs_for_proxy", "proxy_str", "load_pins"]

log = logging.getLogger("proxies")


def load_pins(base_dir: Path) -> ProxyPins:
    """base_dir — папка клиента (см. client_dir)."""
    config_path = base_dir / "config.json"
    proxies_path = base_dir / "proxies.txt"

    cfg = {}
    if config_path.exists():
        cfg = json.loads(config_path.read_text(encoding="utf-8"))

    default_proxy_type = cfg.get("default_proxy_type", "socks5")
    proxies = load_proxies(proxies_path, default_proxy_type)
    if proxies:
        log.info("Загружено прокси: %d (%s)", len(proxies), proxies_path)
    else:
        log.info("Список прокси пуст (%s)", proxies_path)

    return ProxyPins(
        base_dir / "proxy_assignments.json",
        proxies,
        cfg.get("max_accounts_per_proxy", 1),
        proxies_path.name,
        proxies_path=proxies_path,
        default_type=default_proxy_type,
    )
