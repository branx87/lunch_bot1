"""
Добавляет новогодние нерабочие дни в таблицу holidays.

Запуск (на сервере, где крутится бот):
    docker exec lunch_bot python add_new_year_holidays.py

Скрипт идемпотентный: уже добавленные даты не дублируются.
Даты можно задать аргументом:
    docker exec lunch_bot python add_new_year_holidays.py 2027-01-09 2027-01-10
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from database import db  # noqa: E402
from models import Holiday  # noqa: E402

# Нерабочие дни новогодних каникул.
# 02-03 и 09-10 января — выходные (сб-вс), их в список не нужно.
DEFAULT_HOLIDAYS = [
    ("2026-12-31", "Новогодние каникулы"),
    ("2027-01-01", "Новогодние каникулы"),
    ("2027-01-04", "Новогодние каникулы"),
    ("2027-01-05", "Новогодние каникулы"),
    ("2027-01-06", "Новогодние каникулы"),
    ("2027-01-07", "Новогодние каникулы"),
    ("2027-01-08", "Новогодние каникулы"),
]


def main():
    args = sys.argv[1:]
    if args:
        holidays = [(a, "Новогодние каникулы") for a in args]
    else:
        holidays = DEFAULT_HOLIDAYS

    added, skipped = [], []
    with db.get_session() as session:
        for date_str, name in holidays:
            existing = session.query(Holiday).filter(Holiday.date == date_str).first()
            if existing:
                skipped.append(date_str)
                continue
            session.add(Holiday(date=date_str, name=name, is_recurring=False))
            added.append(date_str)
        session.commit()

    print("Добавлено :", ", ".join(added) if added else "—")
    print("Уже было  :", ", ".join(skipped) if skipped else "—")
    print("Бот подхватит праздники автоматически (перечитывает БД раз в 30 секунд).")


if __name__ == "__main__":
    main()
