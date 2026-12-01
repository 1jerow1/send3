"""Межпроцессная защита сессий Telegram в send3."""

import asyncio
import errno
import os
import sqlite3
from contextlib import ExitStack, closing, contextmanager
from hashlib import sha256
from pathlib import Path

if os.name == "nt":
    import msvcrt
else:
    import fcntl


LOCK_DIR = Path(__file__).resolve().parent / ".session_locks"


class SessionLockError(RuntimeError):
    status = "session_lock_error"


class SessionBusyError(SessionLockError):
    status = "session_busy"


@contextmanager
def _lock(name: str):
    try:
        LOCK_DIR.mkdir(exist_ok=True)
        handle = (LOCK_DIR / name).open("a+b")
    except OSError as exc:
        raise SessionLockError("Не удалось открыть файл блокировки сессии") from exc
    # Файл остаётся на месте. ОС снимает блокировку при закрытии файла даже
    # после аварийного завершения, а удаление файла создало бы гонку на Unix.
    with handle:
        try:
            handle.seek(0)
            if os.name == "nt":
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            if exc.errno in (errno.EACCES, errno.EAGAIN, errno.EDEADLK):
                raise SessionBusyError("Сессия занята другим процессом send3") from exc
            raise SessionLockError("Не удалось заблокировать сессию") from exc
        yield


@contextmanager
def process_lock(pid_file: Path):
    """Запрещает двум экземплярам одновременно использовать один PID-файл."""
    canonical = os.path.normcase(str(pid_file.resolve()))
    lock_name = "process-" + sha256(os.fsencode(canonical)).hexdigest()
    with ExitStack() as locks:
        try:
            locks.enter_context(_lock(lock_name))
        except SessionBusyError:
            raise SystemExit(f"Процесс для {pid_file} уже запущен.") from None
        yield


def session_path_lock(session_file: Path):
    """Удерживает путь к сессии на время открытия, переноса или замены файла."""
    try:
        canonical = os.path.normcase(str(session_file.resolve()))
    except OSError as exc:
        raise SessionLockError("Не удалось определить путь к сессии") from exc
    return _lock("path-" + sha256(os.fsencode(canonical)).hexdigest())


def authorization_lock(key: bytes | None):
    """Копии одной авторизации используют одну блокировку, в том числе для tdata."""
    if not isinstance(key, bytes) or not key:
        raise SessionLockError("Не удалось определить ключ авторизации сессии")
    return _lock("auth-" + sha256(key).hexdigest())


def _read_auth_key(session_file: Path) -> bytes | None:
    try:
        uri = session_file.resolve().as_uri() + "?mode=rw"
        with closing(sqlite3.connect(uri, uri=True, timeout=0)) as db:
            table = db.execute(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'sessions'"
            ).fetchone()
            row = db.execute("SELECT auth_key FROM sessions LIMIT 1").fetchone() if table else None
    except (OSError, sqlite3.Error) as exc:
        raise SessionLockError("Не удалось прочитать авторизацию из файла сессии") from exc
    return row[0] if row else None


@contextmanager
def session_lock(session_file: Path):
    with session_path_lock(session_file):
        key = _read_auth_key(session_file)
        if key is None or key == b"":
            yield  # У новой сессии ещё нет ключа, достаточно блокировки файла.
        else:
            with authorization_lock(key):
                del key
                yield


async def disconnect_client(client) -> None:
    """Ждёт закрытия клиента, даже если отменили задачу, владеющую блокировкой."""
    disconnect = asyncio.ensure_future(client.disconnect())
    try:
        await asyncio.shield(disconnect)
    except asyncio.CancelledError:
        while not disconnect.done():
            try:
                await asyncio.shield(disconnect)
            except asyncio.CancelledError:
                continue
        disconnect.result()
        raise
