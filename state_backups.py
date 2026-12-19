"""Проверка и локальные дневные копии состояния одного профиля send3."""

import hashlib
import json
import os
import tempfile
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from zipfile import ZIP_STORED, BadZipFile, ZipFile

from session_locks import process_lock

SENT = "sent_friends.json"
INVITES = "invitations.json"
HISTORIES = (SENT, INVITES)
FILES = (*HISTORIES, "state.json", "warmup_state.json", "invalid_friends.json",
         "no_send_pause.json", "autoreplied.json", "account_activity.json")
KEEP_DAYS = 7


class BackupError(RuntimeError):
    pass


def _digest(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _timestamp(value):
    return isinstance(value, str) and datetime.fromisoformat(value).tzinfo is None


def _count(value):
    return type(value) is int and value >= 0


def validate(name: str, data: dict) -> None:
    """Не выдаём содержимое записей (включая имена получателей) в ошибках."""
    try:
        if not isinstance(data, dict):
            raise ValueError
        if name == "account_activity.json":
            if not isinstance(data.get("channels", {}), dict) or not isinstance(data.get("pairs", []), list):
                raise ValueError
            for pair in data.get("pairs", []):
                if (len(pair["ids"]) != 2 or not all(type(uid) is int for uid in pair["ids"])
                        or not _count(pair["step"]) or not isinstance(pair["script"], str)):
                    raise ValueError
            return
        for key, row in data.items():
            if not key.strip():
                raise ValueError
            if name == SENT:
                ok = _timestamp(row["sent_at"]) and isinstance(row["account"], str) and row["account"]
            elif name == INVITES:
                ok = (_timestamp(row["at"]) and isinstance(row["account"], str) and row["account"]
                      and isinstance(row["status"], str) and row["status"]
                      and (row["user_id"] is None or _count(row["user_id"])))
            elif name == "state.json":
                ok = _timestamp(row["window_start"]) and _count(row["sent"])
            elif name == "warmup_state.json":
                ok = isinstance(row, str) and date.fromisoformat(row).isoformat() == row
            elif name == "invalid_friends.json":
                ok = _count(row["attempts"])
            elif name == "no_send_pause.json":
                ok = _timestamp(row["until"] if isinstance(row, dict) else row)
            elif name == "autoreplied.json":
                ok = _timestamp(row["at"])
            else:
                raise ValueError
            if not ok:
                raise ValueError
    except (ValueError, KeyError, TypeError, AttributeError) as exc:
        raise BackupError(f"{name} – неверная структура данных") from exc


def decode(name: str, raw: bytes) -> dict:
    try:
        data = json.loads(raw.decode("utf-8"))
    except (ValueError, RecursionError) as exc:
        raise BackupError(f"{name} – пустой или повреждённый JSON") from exc
    validate(name, data)
    return data


def atomic_bytes(path: Path, raw: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    f = tempfile.NamedTemporaryFile(dir=path.parent, delete=False, suffix=".tmp")
    tmp = Path(f.name)
    try:
        with f:
            f.write(raw)
            f.flush()
            os.fsync(f.fileno())
        tmp.replace(path)
    finally:
        tmp.unlink(missing_ok=True)


def _folder(path: Path) -> Path:
    if path.name not in FILES:
        raise BackupError("Файл не входит в список резервирования")
    root = path.parent / "backups"
    if root.resolve() != path.parent.resolve() / "backups":
        raise BackupError("Недопустимый путь к копиям")
    return root


def archive(path: Path, day: str) -> Path:
    root = _folder(path)
    try:
        if date.fromisoformat(day).isoformat() != day:
            raise ValueError
    except (ValueError, TypeError) as exc:
        raise BackupError("Некорректная дата") from exc
    target = root / day / (path.name + ".zip")
    if target.resolve() != root.resolve() / day / target.name:
        raise BackupError("Недопустимый путь к архиву")
    return target


def days(path: Path) -> list[str]:
    root = _folder(path)
    if not root.is_dir():
        return []
    found = []
    for folder in root.iterdir():
        try:
            if date.fromisoformat(folder.name).isoformat() == folder.name and archive(path, folder.name).is_file():
                found.append(folder.name)
        except ValueError:
            continue
    return sorted(found, reverse=True)


def _unpack(target: Path, name: str) -> bytes:
    try:
        with ZipFile(target) as z:
            if z.namelist() != [name] or z.getinfo(name).compress_type != ZIP_STORED:
                raise BackupError("Неизвестный формат копии")
            raw = z.read(name)
            if z.comment != _digest(raw).encode():
                raise BackupError("Контрольная сумма не совпадает")
            return raw
    except (BadZipFile, RuntimeError, EOFError, ValueError) as exc:
        raise BackupError(f"{name} – повреждённая копия") from exc


def _snapshot(path: Path, raw: bytes, day: str) -> None:
    target = archive(path, day)
    target.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=target.parent, delete=False, suffix=".tmp") as f:
        tmp = Path(f.name)
    try:
        with ZipFile(tmp, "w") as z:
            z.writestr(path.name, raw)
            z.comment = _digest(raw).encode()
        if _unpack(tmp, path.name) != raw:
            raise BackupError("Ошибка проверки записанной копии")
        tmp.replace(target)
    finally:
        tmp.unlink(missing_ok=True)


def _prune(path: Path) -> None:
    # Не удаляем чужие файлы, повреждённые архивы или последние семь исправных копий.
    versions = days(path)
    if len(versions) <= KEEP_DAYS:
        return
    good = 0
    for day in versions:
        file = archive(path, day)
        try:
            decode(path.name, _unpack(file, path.name))
        except BackupError:
            continue
        good += 1
        if good > KEEP_DAYS:
            file.unlink()
            try:
                file.parent.rmdir()
            except OSError:
                pass  # В папке есть другие копии.


def _head(path: Path) -> Path:
    if path.name not in HISTORIES:
        raise BackupError("Неверное имя файла истории")
    return _folder(path) / (path.stem + ".sha256")


def checkpoint_sent(path: Path, raw: bytes, day: str) -> None:
    """Сохраняем точную последнюю версию до завершения операции отправки."""
    new_day = not archive(path, day).exists()
    _snapshot(path, raw, day)
    atomic_bytes(_head(path), _digest(raw).encode())
    if new_day:
        _prune(path)


def check_history(path: Path, raw: bytes) -> None:
    if path.name not in HISTORIES:
        return
    head = _head(path)
    if not head.exists():
        if days(path):
            raise BackupError("Отсутствует контрольная сумма истории. Проверьте /backups")
        return
    if head.read_bytes() != _digest(raw).encode():
        raise BackupError("История отличается от последней подтверждённой версии. Проверьте /backups")


def read_map(path: Path) -> dict:
    """Чтение защищённого файла, в том числе из обработчиков между циклами."""
    if path.exists():
        raw = path.read_bytes()
        data = decode(path.name, raw)
        check_history(path, raw)
        return data
    if (path.name in HISTORIES and _head(path).exists()) or days(path) or path.with_name(path.name + ".bak").exists():
        raise BackupError(f"{path.name} – основной файл отсутствует")
    return {}


def protect(path: Path, day: str) -> None:
    """Проверка в начале цикла. Не принимаем пропажу ранее сохранённого файла за первый запуск."""
    target = archive(path, day)
    if not path.exists():
        read_map(path)
        return
    raw = path.read_bytes()
    decode(path.name, raw)
    check_history(path, raw)
    if target.exists():
        try:
            if _unpack(target, path.name) == raw and (path.name not in HISTORIES or _head(path).exists()):
                _prune(path)
                return
        except BackupError:
            pass
    if path.name in HISTORIES:
        checkpoint_sent(path, raw, day)
        return
    else:
        _snapshot(path, raw, day)
    _prune(path)


def first_snapshot(path: Path, day: str) -> None:
    if not archive(path, day).exists():
        protect(path, day)


def verify(path: Path, day: str) -> int:
    return len(decode(path.name, _unpack(archive(path, day), path.name)))


def _preserve(path: Path) -> None:
    if path.exists():
        dest = _folder(path) / "before_restore"
        if dest.resolve() != _folder(path).resolve() / "before_restore":
            raise BackupError("Недопустимый путь к исходному файлу")
        atomic_bytes(dest / (datetime.now().strftime("%Y%m%d_%H%M%S_%f_") + path.name), path.read_bytes())


def repair(path: Path) -> str:
    """Для истории требуется точная копия. Для остальных файлов используем прежний резерв .bak."""
    if path.exists():
        try:
            decode(path.name, path.read_bytes())
        except BackupError:
            pass
        else:
            raise BackupError("Рабочий файл читается, автоматическая замена запрещена")
    if path.name not in HISTORIES:
        backup = path.with_name(path.name + ".bak")
        if not backup.is_file() or path.name in ("autoreplied.json", "account_activity.json"):
            raise BackupError("Требуется выбор копии через /backups")
        raw = backup.read_bytes()
        decode(path.name, raw)
        source = ".bak"
        # Не заменяем более свежий дневной снимок устаревшей .bak.
        for day in days(path):
            candidate = archive(path, day)
            if candidate.stat().st_mtime_ns <= backup.stat().st_mtime_ns:
                continue
            try:
                recent = _unpack(candidate, path.name)
                decode(path.name, recent)
            except BackupError:
                continue
            source, raw = day, recent
            break
        _preserve(path)
        atomic_bytes(path, raw)
        return source
    if not _head(path).is_file():
        raise BackupError("Нет подтверждённой версии истории")
    expected = _head(path).read_bytes()
    for source in [path.with_name(path.name + ".bak"), *(archive(path, d) for d in days(path))]:
        try:
            raw = source.read_bytes() if source.suffix == ".bak" else _unpack(source, path.name)
        except (OSError, BackupError):
            continue
        if _digest(raw).encode() == expected:
            decode(path.name, raw)
            _preserve(path)
            atomic_bytes(path, raw)
            return source.parent.name if source.suffix == ".zip" else ".bak"
    raise BackupError("Нет точной копии последней истории")


@dataclass
class Comparison:
    data: dict
    current_count: int | None
    backup_count: int
    signature: str


def compare(path: Path, day: str) -> Comparison:
    raw = _unpack(archive(path, day), path.name)
    data = decode(path.name, raw)
    backup_count = len(data)
    original = path.read_bytes() if path.exists() else None
    try:
        current = decode(path.name, original) if original is not None else None
    except BackupError:
        current = None
    if path.name in HISTORIES:
        # Вернуть старую копию можно только вместе с последней известной историей.
        if not _head(path).is_file():
            raise BackupError("Нет подтверждения полноты истории. Восстановление запрещено")
        head = _head(path).read_bytes()
        if _digest(raw).encode() != head and (current is None or _digest(original).encode() != head):
            raise BackupError("Сначала выберите копию, совпадающую с последней контрольной суммой")
        if current is not None:
            data.update(current)
    elif current is not None and path.name in ("invalid_friends.json", "autoreplied.json"):
        data.update(current)
    before = _digest(original) if original is not None else "-"
    return Comparison(data, len(current) if current is not None else None, backup_count, before + ":" + _digest(raw))


def restore(path: Path, day: str, signature: str) -> int:
    """Повторная сверка под той же блокировкой, что держит broadcast.py."""
    try:
        with process_lock(path.parent / "broadcast.lock"):
            plan = compare(path, day)
            if plan.signature != signature:
                raise BackupError("Данные изменились. Сравните копии заново")
            _preserve(path)
            raw = json.dumps(plan.data, ensure_ascii=False, indent=2).encode()
            if path.name in HISTORIES:
                checkpoint_sent(path, raw, date.today().isoformat())
            atomic_bytes(path, raw)
            return len(plan.data)
    except SystemExit as exc:
        raise BackupError("Остановите broadcast.py этого клиента перед восстановлением") from exc
