import argparse
import json
from collections import Counter
from datetime import date, datetime
from pathlib import Path

from clients import client_dir


def parse_day(arg: str | None) -> date:
    if not arg:
        return date.today()
    return datetime.strptime(arg, "%Y-%m-%d").date()


def main() -> None:
    parser = argparse.ArgumentParser(description="Сколько сообщений отправлено за день")
    parser.add_argument("day", nargs="?", default=None, help="дата YYYY-MM-DD (по умолчанию сегодня)")
    parser.add_argument("--client", default=None, help="имя клиента из clients/ (без него — файлы в send3)")
    args = parser.parse_args()
    day = parse_day(args.day)
    SENT_PATH = client_dir(args.client) / "sent_friends.json"

    if not SENT_PATH.exists():
        print(f"Файл {SENT_PATH.name} не найден")
        return

    data = json.loads(SENT_PATH.read_text(encoding="utf-8"))

    by_account = Counter()
    total = 0
    by_account_all_time = Counter()
    total_all_time = 0
    for entry in data.values():
        if entry.get("delivery_unknown"):
            continue
        account = Path(entry["account"]).name
        by_account_all_time[account] += 1
        total_all_time += 1

        sent_at = datetime.fromisoformat(entry["sent_at"])
        if sent_at.date() != day:
            continue
        by_account[account] += 1
        total += 1

    print(f"Дата: {day.isoformat()}")
    print(f"Всего отправлено: {total}")
    for account, count in by_account.most_common():
        print(f"  [{account}] {count}")

    print()
    print("За всё время:")
    print(f"Всего отправлено: {total_all_time}")
    for account, count in by_account_all_time.most_common():
        print(f"  [{account}] {count}")


if __name__ == "__main__":
    main()
