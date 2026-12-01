"""Сохраняет свободные прокси клиентов send3 рядом с отложенными сессиями."""

import json
from contextlib import ExitStack
from pathlib import Path

from proxies import EMPTY_ARCHIVED_POOL, _file_lock, account_key, parse_proxy_line, proxy_key


def _read_text(path: Path) -> str:
    try:
        return path.read_bytes().decode("utf-8")
    except FileNotFoundError:
        return ""


def _read_map(path: Path) -> dict:
    data = json.loads(_read_text(path) or "{}")
    if not isinstance(data, dict):
        raise ValueError(f"Ожидался JSON-словарь в {path}")
    return data


def _replace_text(path: Path, content: str) -> None:
    temp = path.with_name(f".{path.name}.archive.tmp")
    try:
        temp.write_bytes(content.encode("utf-8"))
        temp.replace(path)
    finally:
        temp.unlink(missing_ok=True)


def archive_unused_proxies(client_dirs: list[Path], autosender_dir: Path, archive: Path) -> int:
    """Переносит адреса без привязок с сохранением полных строк и исходных комментариев."""
    pools = {}
    protected = set()
    with ExitStack() as locks:
        for folder in sorted(set(client_dirs)):
            pins_path = folder / "proxy_assignments.json"
            locks.enter_context(_file_lock(pins_path, timeout=1))
            pins = {account_key(name): v.get("proxy") if isinstance(v, dict) else v
                    for name, v in _read_map(pins_path).items()}
            protected.update(pins.values())
            path = folder / "proxies.txt"
            content = _read_text(path)
            rows = [(line, parse_proxy_line(line)) for line in content.splitlines(keepends=True)]
            candidates = {proxy_key(proxy) for _, proxy in rows if proxy and proxy["type"] != "mtproto"}
            if not candidates:
                continue
            pools[path] = (content, rows)
            if (any(not pins.get(account_key(session)) for session in (folder / "sessions").glob("*.session"))
                    or next((folder / "accounts").rglob("key_datas"), None) is not None):
                # Сначала дать конвертеру и рассылке закрепить прокси за новыми сессиями.
                protected.update(candidates)

        auto_pool = autosender_dir / "proxies.txt"
        auto_pins = autosender_dir / "proxy_bindings.json"
        auto_content, auto_bindings = _read_text(auto_pool), _read_text(auto_pins)
        auto_rows = [*auto_content.splitlines(), *json.loads(auto_bindings or "{}").values()]
        for line in auto_rows:
            proxy = parse_proxy_line(line)
            if proxy:
                protected.add(proxy_key(proxy))

        changes, moved = {}, {}
        for path, (content, rows) in pools.items():
            kept = []
            for line, proxy in rows:
                if proxy and proxy["type"] != "mtproto" and proxy_key(proxy) not in protected:
                    moved[line.strip()] = proxy_key(proxy)
                else:
                    kept.append((line, proxy))
            updated = "".join(line for line, _ in kept)
            if updated != content:
                if not any(proxy for _, proxy in kept) and EMPTY_ARCHIVED_POOL not in updated.splitlines():
                    newline = "\r\n" if "\r\n" in content else "\n"
                    if updated and not updated.endswith(("\n", "\r")):
                        updated += newline
                    updated += EMPTY_ARCHIVED_POOL + newline
                changes[path] = updated
        if not changes:
            return 0
        if (_read_text(auto_pool), _read_text(auto_pins)) != (auto_content, auto_bindings):
            return 0
        if any(_read_text(path) != content for path, (content, _) in pools.items()):
            return 0

        saved = _read_text(archive)
        additions = sorted(moved.keys() - {line.strip() for line in saved.splitlines()})
        if additions:
            archive.parent.mkdir(parents=True, exist_ok=True)
            separator = "\n" if saved and not saved.endswith("\n") else ""
            # Сначала сохраняем полные адреса. Повторный запуск дочистит рабочие списки.
            _replace_text(archive, saved + separator + "\n".join(additions) + "\n")
        if (_read_text(auto_pool), _read_text(auto_pins)) != (auto_content, auto_bindings):
            return 0
        for path, updated in changes.items():
            if _read_text(path) != pools[path][0]:
                raise OSError(f"Список прокси изменился во время переноса: {path}")
            _replace_text(path, updated)
        return len(set(moved.values()))
