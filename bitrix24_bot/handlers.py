"""
Bitrix24 bot command handlers.
Uses the same services as Telegram and VK bots.

Buttons: ACTION=SEND with ACTION_VALUE — the value is sent as a chat message
when clicked, TEXT is only the visual label.
"""
import asyncio
import base64
import logging
import re
from datetime import datetime, timedelta
from time import monotonic

from config import CONFIG
from database import db
from models import User, Order
from services.order_service import (
    get_order_for_date, get_active_orders,
    create_order, cancel_order, modify_quantity,
    get_user_monthly_stats, QUANTITY_MAP,
    SOURCE_BITRIX24, order_source,
    find_employees,
)
from services.menu_service import (get_menu_for_day, format_menu_text, get_week_menus,
                                   get_day_info, format_day_text, DAYS_RU)
from services.time_service import (can_modify_order, order_deadline_message,
                                   is_new_supplier_date, next_orderable_date,
                                   report_target_date, report_date_options,
                                   admin_can_order_date, admin_order_dates,
                                   admin_today_note, workday_offset_for_date)
from services.report_service import (
    generate_provider_report_text,
    generate_accounting_report_file,
    generate_admin_report_file,
    date_caption,
)
from services.user_service import get_user_role, MESSENGER_BITRIX24
from time_config import TIME_CONFIG

logger = logging.getLogger(__name__)

# ------------------------------------------------------------------
# Dialog state storage
# ------------------------------------------------------------------

_state: dict[str, dict] = {}

# Синхронизация сотрудников по первому обращению неизвестного пользователя.
# Не чаще раза в EMPLOYEE_SYNC_COOLDOWN_USER на пользователя и
# EMPLOYEE_SYNC_COOLDOWN_GLOBAL на всех — чтобы не долбить портал.
_employee_sync_lock = asyncio.Lock()
_employee_sync_at: dict[str, float] = {}
_employee_sync_global_at: float = 0.0
EMPLOYEE_SYNC_COOLDOWN_USER = 600   # 10 минут на пользователя
EMPLOYEE_SYNC_COOLDOWN_GLOBAL = 300  # 5 минут на всех

S_STEP   = "step"
S_PERIOD = "period"
S_RTYPE  = "rtype"
S_DAY    = "day"

STEP_IDLE        = "idle"
STEP_PERIOD      = "select_period"
STEP_REPORT_DATE = "select_report_date"
STEP_RTYPE       = "select_rtype"
STEP_MONTH_RANGE = "select_month_range"
STEP_SELECT_DAY  = "select_day"
STEP_ORDER_VIEW  = "order_view"
STEP_MY_ORDERS   = "my_orders"
STEP_STATS       = "stats_period"
STEP_LOCATION    = "select_location"
S_LOCATION_PENDING = "location_pending"

# Админский заказ: за другого сотрудника или для инспектора
STEP_ADMIN_ORDER = "admin_order"
S_KIND  = "kind"
S_EMP   = "emp"
S_DATE  = "date"
S_QTY   = "qty"
S_STAGE = "stage"

STAGE_TYPE    = "type"
STAGE_SEARCH  = "search"
STAGE_DATE    = "date"
STAGE_QTY     = "qty"
STAGE_CONFIRM = "confirm"

# Команды, которые обрабатываются в других ветках бота. Внутри админского
# заказа их нельзя считать поисковым запросом по сотруднику — иначе админ
# не смог бы переключиться на отчёты, не выйдя из заказа.
_BOT_COMMANDS = {
    "главное меню", "/start", "start", "помощь", "help", "/help",
    "отчёты", "отчеты", "/reports",
    "за сегодня", "за месяц", "текущий месяц", "прошлый месяц",
    "тип авто", "тип админский", "тип бухгалтерский", "тип поставщика",
    "заказы сегодня", "быстрый заказ", "мои заказы",
    "меню", "меню на сегодня", "меню на неделю",
    "статистика за месяц", "статистика текущий месяц", "статистика прошлый месяц",
    "уведомления", "уведомления отключить", "уведомления включить",
    "заказать", "заказать порцию", "добавить порцию", "убрать порцию",
    "отменить заказ", "заказать инспектору",
}

# ------------------------------------------------------------------
# Keyboards
# ACTION_VALUE is what gets sent to the bot when button is clicked.
# TEXT is the visual label only.
# ------------------------------------------------------------------

def _kb(*rows):
    return list(rows)


def _btn(text: str, value: str, bg: str = "#29619b") -> dict:
    return {"TEXT": text, "ACTION": "SEND", "ACTION_VALUE": value,
            "BG_COLOR": bg, "TEXT_COLOR": "#fff"}


KB_MAIN_ADMIN = _kb(
    [_btn("📊 Отчёты", "отчёты"), _btn("📋 Заказы сегодня", "заказы сегодня")],
    [_btn("✅ Быстрый заказ", "быстрый заказ", "#2a7a2a"),
     _btn("👨‍💼 Заказать за сотрудника", "заказать за сотрудника", "#7a5c3e")],
    [_btn("📋 Мои заказы", "мои заказы"), _btn("📊 Статистика за месяц", "статистика за месяц", "#555")],
    [_btn("🍽 Меню на сегодня", "меню на сегодня", "#3b7abf"), _btn("📅 Меню на неделю", "меню на неделю", "#3b7abf")],
    [_btn("🔔 Уведомления", "уведомления", "#555")],
)

KB_MAIN_PROVIDER = _kb(
    [_btn("📋 Заказы сегодня", "заказы сегодня")],
)

KB_MAIN_ACCOUNTANT = _kb(
    [_btn("📊 Отчёты", "отчёты")],
)

KB_MAIN_EMPLOYEE = _kb(
    [_btn("✅ Быстрый заказ", "быстрый заказ", "#2a7a2a")],
    [_btn("📋 Мои заказы", "мои заказы"), _btn("📊 Статистика за месяц", "статистика за месяц", "#555")],
    [_btn("🍽 Меню на сегодня", "меню на сегодня", "#3b7abf"), _btn("📅 Меню на неделю", "меню на неделю", "#3b7abf")],
    [_btn("🔔 Уведомления", "уведомления", "#555")],
)

KB_PERIOD = _kb(
    [_btn("📅 За сегодня", "за сегодня", "#3b7abf"),
     _btn("📆 За месяц",   "за месяц",   "#3b7abf")],
    [_btn("🏠 Главное меню", "главное меню", "#555")],
)

KB_STATS_PERIOD = _kb(
    [_btn("📅 Текущий месяц", "статистика текущий месяц", "#3b7abf"),
     _btn("📆 Прошлый месяц", "статистика прошлый месяц", "#555")],
    [_btn("🏠 Главное меню", "главное меню", "#555")],
)

KB_RTYPE_ADMIN = _kb(
    [_btn("👨‍💼 Админский",    "тип админский",     "#29619b"),
     _btn("💰 Бухгалтерский", "тип бухгалтерский", "#5c7a3e"),
     _btn("📦 Поставщика",    "тип поставщика",    "#7a5c3e")],
    [_btn("🏠 Главное меню", "главное меню", "#555")],
)

KB_RTYPE_LIMITED = _kb(
    [_btn("📊 Мой отчёт", "тип авто", "#29619b")],
    [_btn("🏠 Главное меню", "главное меню", "#555")],
)

KB_MONTH_RANGE = _kb(
    [_btn("📅 Текущий месяц", "текущий месяц", "#3b7abf"),
     _btn("📆 Прошлый месяц", "прошлый месяц", "#3b7abf")],
    [_btn("🏠 Главное меню", "главное меню", "#555")],
)


def _location_kb() -> list:
    return _kb(
        [_btn(loc, f"выбрать локацию {loc}", "#3b7abf") for loc in CONFIG.locations],
    )


def _build_select_day_kb() -> list:
    from services.menu_service import get_week_menus
    DAYS_SHORT = ["Пн", "Вт", "Ср", "Чт", "Пт", "Сб", "Вс"]
    week = get_week_menus(CONFIG)
    buttons = []
    for day in week:
        if day["is_weekend"] or day["is_holiday"] or not day["menu"]:
            continue
        offset = day["day_offset"]
        date_str = day["target_date"].strftime("%d.%m")
        day_short = DAYS_SHORT[day["target_date"].weekday()]
        label = f"{'Сегодня' if offset == 0 else 'Завтра' if offset == 1 else day_short} {date_str}"
        buttons.append(_btn(f"📅 {label}", f"день {offset}", "#3b7abf"))
    rows = [buttons[i:i+2] for i in range(0, len(buttons), 2)]
    rows.append([_btn("🏠 Главное меню", "главное меню", "#555")])
    return _kb(*rows)


def _order_view_kb(has_order: bool, can_modify: bool, user_db_id: int = None,
                   is_for_inspector: bool = False) -> list:
    rows = []
    if not has_order:
        if can_modify and CONFIG.are_orders_accepted_now():
            rows.append([_btn("✅ Заказать 1 порцию", "заказать порцию", "#2a7a2a")])
            # Кнопка заказа для инспектора (проверка по bitrix_id)
            if user_db_id and _can_order_for_inspector(user_db_id):
                rows.append([_btn("🕵️ Заказать инспектору", "заказать инспектору", "#7a5c3e")])
    else:
        if can_modify:
            rows.append([
                _btn("➕ Добавить порцию", "добавить порцию", "#2a7a2a"),
                _btn("➖ Убрать порцию",   "убрать порцию",   "#7a5c3e"),
            ])
            # Отмена доступна, пока не истёк срок заказа.
            # Глобальный флаг «приём отключён» на отмену не влияет.
            rows.append([_btn("❌ Отменить заказ", "отменить заказ", "#7a2a2a")])
            # Кнопка инспектора видна и при своём заказе — можно сразу
            # переключиться, не отменяя заказ вручную.
            if (user_db_id and _can_order_for_inspector(user_db_id)
                    and not is_for_inspector):
                rows.append([_btn("🕵️ Заказать инспектору", "заказать инспектору", "#7a5c3e")])
    rows.append([_btn("🏠 Главное меню", "главное меню", "#555")])
    return _kb(*rows)


def _order_view_kb_from(order, can_modify: bool, user_db_id: int = None) -> list:
    """Клавиатура дня по объекту заказа (в т.ч. признак «для инспектора»)."""
    return _order_view_kb(
        order is not None,
        can_modify,
        user_db_id,
        is_for_inspector=bool(order and getattr(order, "is_for_inspector", False)),
    )


def _week_day_order_kb(day_offset: int, has_order: bool, can_modify: bool, qty: int = 0,
                       user_db_id: int = None, is_for_inspector: bool = False) -> list:
    rows = []
    if not has_order:
        if can_modify and CONFIG.are_orders_accepted_now():
            rows.append([_btn("✅ Заказать", f"заказать день {day_offset}", "#2a7a2a")])
            if user_db_id and _can_order_for_inspector(user_db_id):
                rows.append([_btn("🕵️ Заказать инспектору", f"инспектор день {day_offset}", "#7a5c3e")])
    else:
        if can_modify:
            rows.append([
                _btn("➕ Добавить", f"добавить день {day_offset}", "#2a7a2a"),
                _btn("➖ Убрать",   f"убрать день {day_offset}",   "#7a5c3e"),
            ])
            rows.append([_btn(f"❌ Отменить ({qty} порц.)", f"отменить день {day_offset}", "#7a2a2a")])
            if user_db_id and _can_order_for_inspector(user_db_id) and not is_for_inspector:
                rows.append([_btn("🕵️ Заказать инспектору", f"инспектор день {day_offset}", "#7a5c3e")])
    return rows


def _my_orders_kb(orders: list) -> list:
    rows = []
    for order in orders:
        date_str = order.target_date.strftime("%d.%m")
        rows.append([_btn(
            f"❌ Отменить {date_str} ({order.quantity} порц.)",
            f"отменить {date_str}",
            "#7a2a2a",
        )])
    rows.append([_btn("🏠 Главное меню", "главное меню", "#555")])
    return _kb(*rows)


def _notifications_kb(enabled: bool) -> list:
    if enabled:
        return _kb(
            [_btn("🔕 Отключить напоминания", "уведомления отключить", "#7a2a2a")],
            [_btn("🏠 Главное меню", "главное меню", "#555")],
        )
    return _kb(
        [_btn("🔔 Включить напоминания", "уведомления включить", "#2a7a2a")],
        [_btn("🏠 Главное меню", "главное меню", "#555")],
    )


def _report_dates_kb() -> list:
    """Клавиатура выбора дня для дневного отчёта."""
    rows = []
    row = []
    for d, label in report_date_options():
        row.append(_btn(label, f"отчёт {d.isoformat()}", "#3b7abf"))
        if len(row) == 2:
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    rows.append([_btn("🏠 Главное меню", "главное меню", "#555")])
    return rows


def _admin_order_type_kb() -> list:
    """Клавиатура выбора типа админского заказа."""
    return _kb(
        [_btn("🍽 Заказ сотруднику", "админ тип сотруднику", "#2a7a2a")],
        [_btn("🕵️ Заказ инспектору", "админ тип инспектору", "#7a5c3e")],
        [_btn("🏠 Главное меню", "главное меню", "#555")],
    )


def _admin_order_dates_kb() -> list:
    """Клавиатура выбора даты для админского заказа."""
    today = datetime.now(TIME_CONFIG.TIMEZONE).date()
    rows = []
    row = []
    for d in admin_order_dates():
        if d == today:
            label = f"Сегодня {d.strftime('%d.%m')}"
        else:
            label = f"{DAYS_RU[d.weekday()]} {d.strftime('%d.%m')}"
        row.append(_btn(label, f"админ дата {d.isoformat()}", "#3b7abf"))
        if len(row) == 2:
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    rows.append([_btn("🏠 Главное меню", "главное меню", "#555")])
    return rows


def _admin_order_qty_kb() -> list:
    """Клавиатура выбора количества порций."""
    return _kb(
        [_btn(str(i), f"админ количество {i}", "#2a7a2a")
         for i in range(1, TIME_CONFIG.MAX_PORTIONS + 1)],
        [_btn("🏠 Главное меню", "главное меню", "#555")],
    )


def _admin_order_confirm_kb() -> list:
    """Клавиатура подтверждения админского заказа."""
    return _kb(
        [_btn("✅ Оформить заказ", "админ создать", "#2a7a2a")],
        [_btn("🏠 Главное меню", "главное меню", "#555")],
    )


def _admin_employee_label(emp: dict) -> str:
    """Подпись сотрудника в кнопке выбора."""
    label = emp.get("full_name") or "Без имени"
    detail = emp.get("position") or emp.get("location")
    if detail:
        label += f" — {detail}"
    if emp.get("bitrix_id"):
        label += f" (B24: {emp['bitrix_id']})"
    else:
        label += " ⚠️ нет Bitrix ID"
    return label


def _admin_date_label(target_date) -> str:
    today = datetime.now(TIME_CONFIG.TIMEZONE).date()
    if target_date == today:
        return f"Сегодня {target_date.strftime('%d.%m')}"
    return f"{DAYS_RU[target_date.weekday()]} {target_date.strftime('%d.%m')}"


def _admin_date_prompt(kind: str, emp: dict) -> str:
    """Текст шага выбора даты."""
    header = "🕵️ Заказ инспектору" if kind == "inspector" else "🍽 Заказ сотруднику"
    role = "Организатор" if kind == "inspector" else "Сотрудник"
    text = f"{header}\n{role}: {emp.get('full_name')}\n\nВыберите дату обеда:"
    note = admin_today_note()
    if note:
        text += f"\n\n{note}"
    return text


def _admin_confirm_text(kind: str, emp: dict, target_date, qty: int) -> str:
    """Текст подтверждения админского заказа."""
    if kind == "inspector":
        lines = [
            "🕵️ Заказ для инспектора (расходы компании)",
            f"Организатор: {emp.get('full_name')}",
        ]
    else:
        lines = [
            "🍽 Заказ сотруднику",
            f"Сотрудник: {emp.get('full_name')}",
        ]
    lines.append(f"Дата: {_admin_date_label(target_date)}")
    lines.append(f"Порций: {qty}")
    lines.append("")
    lines.append("Всё верно?")
    return "\n".join(lines)


def _main_kb(role: str) -> list:
    if role == "admin":
        base = KB_MAIN_ADMIN
    elif role == "accountant":
        base = KB_MAIN_ACCOUNTANT
    elif role == "employee":
        base = KB_MAIN_EMPLOYEE
    else:
        base = KB_MAIN_PROVIDER

    if role not in ("admin", "provider"):
        return base

    # Под новым поставщиком заказ на сегодня не принимается, поэтому
    # кнопка называет конкретный день — ближайший с обедами.
    label = f"📋 Заказы на {report_target_date().strftime('%d.%m')}"

    result = []
    for row in base:
        new_row = []
        for btn in row:
            if btn.get("ACTION_VALUE") == "заказы сегодня":
                btn = dict(btn)
                btn["TEXT"] = label
            new_row.append(btn)
        result.append(new_row)
    return result


# ------------------------------------------------------------------
# Entry point
# ------------------------------------------------------------------

async def _sync_employee_if_needed(from_user_id: int) -> bool:
    """Подтягивает сотрудников из Bitrix24, если пользователя нет в базе.

    Список сотрудников обновляется раз в сутки (18:00), а новый сотрудник
    может написать в чат сразу после приёма. Telegram и VK в том же случае
    делают запрос к Bitrix24 при первом обращении — здесь нужно то же самое,
    иначе чат-бот отвечает «Вы не зарегистрированы» тому, кто в системе уже есть.
    """
    global _employee_sync_global_at

    key = str(from_user_id)
    now = monotonic()

    if now - _employee_sync_at.get(key, 0) < EMPLOYEE_SYNC_COOLDOWN_USER:
        return False
    if now - _employee_sync_global_at < EMPLOYEE_SYNC_COOLDOWN_GLOBAL:
        # Синхронизация недавно была — возможно, она уже добавила сотрудника
        return False

    async with _employee_sync_lock:
        now = monotonic()
        if now - _employee_sync_at.get(key, 0) < EMPLOYEE_SYNC_COOLDOWN_USER:
            return False
        if now - _employee_sync_global_at < EMPLOYEE_SYNC_COOLDOWN_GLOBAL:
            return False

        from bitrix.sync import BitrixSync
        bitrix_sync = BitrixSync()
        try:
            stats = await bitrix_sync.sync_employees()
            logger.info(
                "[B24Bot] Синхронизация сотрудников для user=%s: %s",
                from_user_id, stats
            )
        except Exception as e:
            logger.error(
                f"[B24Bot] Ошибка синхронизации сотрудников: {e}", exc_info=True
            )
            return False
        finally:
            await bitrix_sync.close()

        _employee_sync_at[key] = monotonic()
        _employee_sync_global_at = monotonic()
        return True


async def handle_message(
    dialog_id: str,
    from_user_id: int,
    text: str,
    command: str = "",
    command_params: str = "",
) -> list[dict]:
    role = get_user_role(from_user_id, MESSENGER_BITRIX24, CONFIG)
    if not role:
        # Сотрудник мог быть принят недавно — подтягиваем список из Bitrix24
        # и проверяем ещё раз (так же, как Telegram и VK при первом обращении).
        if await _sync_employee_if_needed(from_user_id):
            role = get_user_role(from_user_id, MESSENGER_BITRIX24, CONFIG)

    if not role:
        return [_msg(
            "⛔ Вы не найдены в списке сотрудников.\n\n"
            "Попробуйте написать ещё раз через пару минут — бот заново "
            "запросит список сотрудников из Битрикс24.\n"
            "Если не получилось — обратитесь к администратору."
        )]

    raw = text.strip().lower()

    # Global resets
    if raw in ("главное меню", "/start", "start", "помощь", "help", "/help"):
        _state.pop(dialog_id, None)
        return [_msg(_help_text(role), keyboard=_main_kb(role), replace=True)]

    state = _state.get(dialog_id, {S_STEP: STEP_IDLE})
    step  = state.get(S_STEP, STEP_IDLE)

    # ---- Админский заказ: за другого сотрудника или для инспектора ----
    if role == "admin":
        admin_order = await _handle_admin_order(dialog_id, from_user_id, raw, state, step)
        if admin_order is not None:
            return admin_order
        # Поток мог сбросить состояние (например, админ отправил команду бота) —
        # перечитываем, чтобы маршрутизация шла по актуальному шагу.
        state = _state.get(dialog_id, {S_STEP: STEP_IDLE})
        step = state.get(S_STEP, STEP_IDLE)

    # Employee ordering commands
    _employee_root = {"заказать", "мои заказы", "меню", "быстрый заказ", "меню на сегодня", "меню на неделю",
                       "статистика за месяц", "статистика текущий месяц", "статистика прошлый месяц",
                       "уведомления", "уведомления отключить", "уведомления включить",
                       "заказать инспектору"}
    _employee_ctx  = {"заказать порцию", "добавить порцию", "убрать порцию", "отменить заказ", "заказать инспектору"}
    _employee_steps = {STEP_SELECT_DAY, STEP_ORDER_VIEW, STEP_MY_ORDERS, STEP_STATS, STEP_LOCATION}

    _is_employee_action = (
        raw in _employee_root or
        bool(re.match(r'^(заказать|добавить|убрать|отменить|инспектор) день \d+$', raw)) or
        (step in _employee_steps and (
            raw in _employee_ctx or
            bool(re.match(r'^день \d+$', raw)) or
            bool(re.match(r'^отменить \d{2}\.\d{2}$', raw)) or
            raw.startswith("выбрать локацию ")
        ))
    )
    if role == "employee" or (role == "admin" and _is_employee_action):
        return await _handle_employee(dialog_id, from_user_id, raw, state, step, role)

    # Admin / provider / accountant — reports routing
    if raw in ("отчёты", "отчеты", "/reports"):
        _state[dialog_id] = {S_STEP: STEP_PERIOD}
        return [_msg("Выберите период:", keyboard=KB_PERIOD, replace=True)]

    if raw == "заказы сегодня":
        _state.pop(dialog_id, None)
        return await _do_orders_for_day(role)

    # ---- SELECT REPORT DATE ----
    if step == STEP_REPORT_DATE:
        target = None
        if raw.startswith("отчёт "):
            try:
                target = datetime.strptime(
                    raw[len("отчёт "):].strip(), "%Y-%m-%d").date()
            except ValueError:
                target = None
        if target:
            _state[dialog_id] = {
                S_STEP: STEP_RTYPE, S_PERIOD: "day", S_DAY: target.isoformat()
            }
            kb = KB_RTYPE_ADMIN if role == "admin" else KB_RTYPE_LIMITED
            return [_msg("Выберите тип отчёта:", keyboard=kb, replace=True)]
        return [_msg("Выберите день для отчёта:", keyboard=_report_dates_kb(), replace=True)]

    # ---- SELECT PERIOD ----
    if step == STEP_PERIOD or raw in ("за сегодня", "за месяц"):
        if raw == "за сегодня":
            _state[dialog_id] = {S_STEP: STEP_REPORT_DATE, S_PERIOD: "day"}
            return [_msg("Выберите день для отчёта:", keyboard=_report_dates_kb(), replace=True)]

        if raw == "за месяц":
            _state[dialog_id] = {S_STEP: STEP_MONTH_RANGE, S_PERIOD: "month"}
            kb = KB_RTYPE_ADMIN if role == "admin" else KB_RTYPE_LIMITED
            return [_msg("Выберите тип отчёта:", keyboard=kb, replace=True)]

        return [_msg("Используйте кнопки ниже:", keyboard=KB_PERIOD, replace=True)]

    # ---- SELECT REPORT TYPE ----
    if step == STEP_RTYPE:
        period = state.get(S_PERIOD, "day")
        rtype  = _parse_rtype(raw, role)
        if rtype is None:
            kb = KB_RTYPE_ADMIN if role == "admin" else KB_RTYPE_LIMITED
            return [_msg("Используйте кнопки ниже:", keyboard=kb, replace=True)]

        if period == "day":
            _state.pop(dialog_id, None)
            target = state.get(S_DAY)
            target_date = None
            if target:
                try:
                    target_date = datetime.strptime(target, "%Y-%m-%d").date()
                except ValueError:
                    target_date = None
            return await _do_report(rtype, "day", role, target_date)

        _state[dialog_id] = {S_STEP: STEP_MONTH_RANGE, S_PERIOD: "month", S_RTYPE: rtype}
        return [_msg("Выберите период:", keyboard=KB_MONTH_RANGE, replace=True)]

    # ---- SELECT MONTH RANGE ----
    if step == STEP_MONTH_RANGE:
        rtype = state.get(S_RTYPE)
        if rtype is None:
            rtype = _parse_rtype(raw, role)
            if rtype is None:
                kb = KB_RTYPE_ADMIN if role == "admin" else KB_RTYPE_LIMITED
                _state[dialog_id] = {S_STEP: STEP_RTYPE, S_PERIOD: "month"}
                return [_msg("Выберите тип отчёта:", keyboard=kb)]
            _state[dialog_id] = {S_STEP: STEP_MONTH_RANGE, S_PERIOD: "month", S_RTYPE: rtype}
            return [_msg("Выберите период:", keyboard=KB_MONTH_RANGE, replace=True)]

        if raw in ("текущий месяц", "текущий"):
            _state.pop(dialog_id, None)
            return await _do_report(rtype, "month_current", role)

        if raw in ("прошлый месяц", "прошлый"):
            _state.pop(dialog_id, None)
            return await _do_report(rtype, "month_prev", role)

        return [_msg("Используйте кнопки ниже:", keyboard=KB_MONTH_RANGE, replace=True)]

    return [_msg(_help_text(role), keyboard=_main_kb(role))]


# ------------------------------------------------------------------
# Helpers
# ------------------------------------------------------------------

def _parse_rtype(raw: str, role: str) -> str | None:
    if raw == "тип авто":
        return role
    if raw == "тип админский":
        return "admin"
    if raw == "тип бухгалтерский":
        return "accounting"
    if raw == "тип поставщика":
        return "provider"
    return None


async def _sync_orders_before_report():
    """Фоновая синхронизация заказов с Bitrix перед формированием отчёта.
    Аналогично Telegram bot в handlers/base_handlers.py:admin_reports_menu."""
    try:
        from bitrix.sync import BitrixSync
        async with BitrixSync() as sync:
            end_date = datetime.now().strftime('%Y-%m-%d')
            start_date = (datetime.now() - timedelta(days=2)).strftime('%Y-%m-%d')
            await sync.sync_orders(start_date, end_date, incremental=True)
            logger.info("✅ Фоновая синхронизация перед отчётом B24 выполнена")
    except Exception as e:
        logger.error(f"Ошибка фоновой синхронизации перед отчётом B24: {e}")


async def _do_orders_for_day(role: str, target_date=None) -> list[dict]:
    """Список заказов за ближайший день с обедами.

    Под новым поставщиком заказ на сегодня не принимается, поэтому
    «заказы сегодня» — это ближайший рабочий день с обедами.
    """
    if target_date is None:
        target_date = report_target_date()
    caption_text = date_caption(target_date)

    # Синхронизация статусов с Bitrix перед формированием отчёта
    await _sync_orders_before_report()

    # caption — keyword: сессия в _run_sync подставляется после позиционных аргументов
    text, _ = await _run_sync(
        generate_provider_report_text, target_date, target_date, caption=caption_text
    )
    messages = [_msg(text)]

    if role == "admin":
        file_path, file_name, caption = await _run_sync(
            generate_admin_report_file, target_date, target_date,
            is_daily=True, caption=caption_text
        )
        if file_path:
            messages.append(_msg(caption, file_path=file_path, file_name=file_name))
        else:
            messages.append(_msg(caption))

    messages[-1]["keyboard"] = _main_kb(role)
    return messages


async def _do_report(rtype: str, period: str, role: str, target_date=None) -> list[dict]:
    now   = datetime.now(CONFIG.timezone)
    today = now.date()

    # Синхронизация статусов с Bitrix перед формированием отчёта
    await _sync_orders_before_report()

    if period == "day":
        if target_date is None:
            target_date = report_target_date()
        start_date = end_date = target_date
    elif period == "month_current":
        start_date = today.replace(day=1)
        end_date   = today
    else:
        first_this = today.replace(day=1)
        last_prev  = first_this - timedelta(days=1)
        start_date = last_prev.replace(day=1)
        end_date   = last_prev

    if rtype == "accountant":
        rtype = "accounting"

    messages = []
    caption_text = date_caption(start_date) if period == "day" else None

    if rtype in ("admin", "provider"):
        # caption — keyword: сессия в _run_sync подставляется после позиционных аргументов
        text, _ = await _run_sync(
            generate_provider_report_text, start_date, end_date, caption=caption_text
        )
        messages.append(_msg(text))

    if rtype == "admin":
        file_path, file_name, caption = await _run_sync(
            generate_admin_report_file, start_date, end_date,
            is_daily=(period == "day"), caption=caption_text
        )
        if file_path:
            messages.append(_msg(caption, file_path=file_path, file_name=file_name))
        else:
            messages.append(_msg(caption))

    elif rtype == "accounting":
        file_path, file_name, caption = await _run_sync(
            generate_accounting_report_file, start_date, end_date
        )
        if file_path:
            messages.append(_msg(caption, file_path=file_path, file_name=file_name))
        else:
            messages.append(_msg(caption))

    if not messages:
        return [_msg("Нет данных за выбранный период.", keyboard=_main_kb(role))]

    last = messages[-1]
    if "keyboard" not in last:
        last["keyboard"] = _main_kb(role)
    return messages


def _help_text(role: str) -> str:
    lines = ["[B]Бот ЕРС Обеды[/B]\n"]
    if role in ("admin", "provider"):
        lines.append("📋 [B]заказы сегодня[/B] — список заказов на ближайший день с обедами")
    if role in ("admin", "provider", "accountant"):
        lines.append("📊 [B]отчёты[/B] — формирование отчётов")
    if role in ("admin", "employee"):
        lines.append("✅ [B]быстрый заказ[/B] — заказать 1 порцию на ближайший рабочий день")
        lines.append("📋 [B]мои заказы[/B] — посмотреть и отменить заказы")
        lines.append("📊 [B]статистика за месяц[/B] — сводка заказов за месяц")
        lines.append("🍽 [B]меню на сегодня[/B] — меню и управление заказом на сегодня")
        lines.append("📅 [B]меню на неделю[/B] — меню и заказы на ближайшие дни")
    return "\n".join(lines)


def _md_to_b24(text: str) -> str:
    return re.sub(r'\*([^*]+)\*', r'[B]\1[/B]', text)


def _msg(text: str, keyboard=None, file_path: str = None, file_name: str = None,
         replace: bool = False) -> dict:
    m = {"text": _md_to_b24(text)}
    if keyboard is not None:
        m["keyboard"] = keyboard
    if replace:
        m["replace"] = True
    if file_path and file_name:
        try:
            with open(file_path, "rb") as f:
                m["file_base64"] = base64.b64encode(f.read()).decode("ascii")
            m["file_name"] = file_name
        except Exception as e:
            logger.error(f"[B24Bot] Ошибка чтения файла {file_path}: {e}")
    return m


# ------------------------------------------------------------------
# Helper: run synchronous DB call in thread pool
# ------------------------------------------------------------------

def _run_in_session(fn, *args, **kwargs):
    with db.get_session() as session:
        return fn(*args, session, **kwargs)


async def _run_sync(fn, *args, **kwargs):
    loop = asyncio.get_event_loop()
    return await loop.run_in_executor(None, lambda: _run_in_session(fn, *args, **kwargs))


# ------------------------------------------------------------------
# Employee DB helpers
# ------------------------------------------------------------------

def _get_notifications_state(user_db_id: int, session) -> bool:
    user = session.query(User).filter(User.id == user_db_id).first()
    return user.notifications_enabled if user else True


def _set_notifications(user_db_id: int, enabled: bool, session) -> bool:
    user = session.query(User).filter(User.id == user_db_id).first()
    if user:
        user.notifications_enabled = enabled
        session.commit()
    return enabled


def _fetch_user_db_id(bitrix_user_id: int, session) -> int | None:
    user = session.query(User).filter(
        User.bitrix_id == bitrix_user_id,
        User.is_deleted == False,
    ).first()
    return user.id if user else None


def _fetch_user_location(bitrix_user_id: int, session) -> str | None:
    user = session.query(User).filter(
        User.bitrix_id == bitrix_user_id,
        User.is_deleted == False,
    ).first()
    return user.location if user else None


async def _check_location_or_prompt(
    dialog_id: str, from_user_id: int, user_db_id: int, pending_action: dict
) -> list[dict] | None:
    """Check user location. Returns location prompt message if missing, None if OK."""
    location = await _run_sync(_fetch_user_location, from_user_id)
    if location:
        return None
    _state[dialog_id] = {S_STEP: STEP_LOCATION, S_LOCATION_PENDING: pending_action}
    return [_msg("📍 Выберите объект для заказа:", keyboard=_location_kb(), replace=True)]


def _fetch_order_view(user_db_id: int, day_offset: int, session) -> tuple:
    day_info = get_day_info(day_offset, CONFIG)
    menu_text = format_day_text(day_info)
    target_date = day_info['target_date']

    order = get_order_for_date(user_db_id, target_date, session)
    if order:
        session.expunge(order)

    # Срок заказа (только время): глобальный флаг заказов проверяется отдельно,
    # чтобы кнопка отмены оставалась доступной при отключённом приёме.
    can_modify = can_modify_order(target_date, True)
    return menu_text, order, target_date, can_modify


def _is_holiday(target_date) -> bool:
    """Праздник ли дата. CONFIG сам перечитывает праздники из БД."""
    try:
        return target_date.isoformat() in CONFIG.holidays
    except AttributeError:
        return False


def _order_status_text(order) -> str:
    """Формирует текст статуса заказа"""
    if not order:
        return "\n[B]Заказ не оформлен[/B]"
    if order.is_for_inspector:
        return f"\n[B]🕵️ Заказ для инспектора: {order.quantity} порц.[/B]"
    return f"\n[B]Заказано: {order.quantity} порц.[/B]"


def _fetch_active_orders(user_db_id: int, session) -> list:
    now = datetime.now(TIME_CONFIG.TIMEZONE).date()
    orders = get_active_orders(user_db_id, now, session)
    for o in orders:
        session.expunge(o)
    return orders


def _can_order_for_inspector(user_db_id: int) -> bool:
    """Проверяет по bitrix_id пользователя, может ли он заказывать для инспектора"""
    try:
        with db.get_session() as session:
            user = session.query(User.bitrix_id).filter(User.id == user_db_id).first()
            if user and user.bitrix_id:
                return user.bitrix_id in CONFIG.inspector_allowed_bitrix_ids
    except Exception as e:
        logger.error(f"Ошибка проверки прав инспектора: {e}")
    return False


def _do_create_order_db(user_db_id: int, day_offset: int, session) -> str:
    # Заглушка: приём заказов выключен админом в общем на все мессенджеры
    if not CONFIG.are_orders_accepted_now():
        return "ℹ️ Приём заказов временно приостановлен."

    menu, day_name, target_date = get_menu_for_day(day_offset, CONFIG)
    now = datetime.now(TIME_CONFIG.TIMEZONE)

    if target_date.weekday() in TIME_CONFIG.WEEKEND_DAYS:
        return "ℹ️ Заказы на выходные не принимаются."

    if not can_modify_order(target_date, CONFIG.are_orders_accepted_now()):
        return order_deadline_message(target_date)

    order, err = create_order(user_db_id, target_date, session, is_preliminary=(day_offset > 0),
                              source=SOURCE_BITRIX24)
    if err:
        return f"ℹ️ {err}"
    return f"✅ Заказ на {target_date.strftime('%d.%m')} оформлен — 1 порция."


def _do_create_inspector_order_db(user_db_id: int, day_offset: int, session) -> str:
    """Создаёт заказ для инспектора (расходы компании)"""
    from datetime import datetime

    # Заглушка: приём заказов выключен админом в общем на все мессенджеры
    if not CONFIG.are_orders_accepted_now():
        return "ℹ️ Приём заказов временно приостановлен."

    menu, day_name, target_date = get_menu_for_day(day_offset, CONFIG)
    now = datetime.now(TIME_CONFIG.TIMEZONE)

    if target_date.weekday() in TIME_CONFIG.WEEKEND_DAYS:
        return "ℹ️ Заказы на выходные не принимаются."

    if not can_modify_order(target_date, CONFIG.are_orders_accepted_now()):
        return order_deadline_message(target_date)

    # Проверяем существующий заказ
    existing = get_order_for_date(user_db_id, target_date, session)
    if existing and getattr(existing, "is_for_inspector", False):
        return "ℹ️ Заказ для инспектора уже оформлен."

    # Личный заказ заменяем на заказ для инспектора — не заставляем
    # сначала отменять вручную.
    replaced = False
    if existing:
        existing.is_cancelled = True
        existing.order_time = now.strftime("%H:%M:%S")
        replaced = True

    quantity = 1
    order = Order(
        user_id=user_db_id,
        target_date=target_date,
        order_time=now.strftime("%H:%M:%S"),
        quantity=quantity,
        bitrix_quantity_id=QUANTITY_MAP[1],
        is_active=True,
        is_preliminary=(day_offset > 0 and not is_new_supplier_date(target_date)),
        is_for_inspector=True,
        source=SOURCE_BITRIX24,
        created_at=now.replace(tzinfo=None),
    )
    session.add(order)
    if replaced:
        return (f"✅ 🕵️ Заказ для инспектора на {target_date.strftime('%d.%m')} оформлен — 1 порция "
                "(ваш личный заказ заменён).")
    return f"✅ 🕵️ Заказ для инспектора на {target_date.strftime('%d.%m')} оформлен — 1 порция."


def _do_cancel_order_db(user_db_id: int, target_date, session) -> str:
    # Отмена доступна всегда, пока не истёк срок заказа.
    # Глобальный флаг «приём отключён» на отмену не влияет.
    if not can_modify_order(target_date, True):
        return order_deadline_message(target_date, action='cancel')

    order, err = cancel_order(user_db_id, target_date, session)
    if err:
        return f"ℹ️ {err}"
    return f"✅ Заказ на {target_date.strftime('%d.%m')} отменён."


def _fetch_week_order_status(user_db_id: int, days: list, session) -> list:
    now_local = datetime.now(TIME_CONFIG.TIMEZONE)
    results = []
    for day in days:
        offset      = day["day_offset"]
        target_date = day["target_date"]
        menu_text   = format_day_text(day)
        order       = get_order_for_date(user_db_id, target_date, session)
        has_order   = order is not None
        can_modify  = can_modify_order(target_date, True)
        qty = order.quantity if has_order else 0
        is_for_inspector = bool(order and getattr(order, "is_for_inspector", False))
        if order:
            session.expunge(order)
        results.append({
            "offset":      offset,
            "target_date": target_date,
            "menu_text":   menu_text,
            "has_order":   has_order,
            "can_modify":  can_modify,
            "qty":         qty,
            "is_holiday":  day["is_holiday"],
            "is_for_inspector": is_for_inspector,
        })
    return results


def _do_modify_qty_db(user_db_id: int, day_offset: int, delta: int, session) -> str:
    menu, day_name, target_date = get_menu_for_day(day_offset, CONFIG)
    now = datetime.now(TIME_CONFIG.TIMEZONE)

    if not can_modify_order(target_date, CONFIG.are_orders_accepted_now()):
        return order_deadline_message(target_date, action='modify')

    new_qty, order, err = modify_quantity(user_db_id, target_date, delta, session)
    if err:
        return f"ℹ️ {err}"
    if new_qty == 0:
        order.is_cancelled = True
        return f"✅ Заказ на {target_date.strftime('%d.%m')} отменён."
    return f"✅ Количество порций: {new_qty}."


# ------------------------------------------------------------------
# Админский заказ: за другого сотрудника или для инспектора
# ------------------------------------------------------------------

def _parse_iso_date(value):
    """Дата из ISO-строки (None, если разобрать не удалось)."""
    if not value:
        return None
    try:
        return datetime.strptime(value, "%Y-%m-%d").date()
    except (TypeError, ValueError):
        return None


def _fetch_employee(emp_id: int, session):
    """Данные сотрудника по внутреннему id."""
    row = session.query(User).filter(User.id == emp_id).first()
    if not row:
        return None
    return {
        "id": row.id,
        "full_name": row.full_name,
        "position": row.position,
        "department": row.department,
        "location": row.location,
        "bitrix_id": row.bitrix_id,
    }


def _find_employees(query: str, session, limit: int = 10):
    """Поиск сотрудников по ФИО или Bitrix ID."""
    return find_employees(query, session, limit=limit)


def _admin_create_order(emp_id: int, target_date, quantity: int, is_for_inspector: bool, session):
    """Создаёт админский заказ. Возвращает (текст, успех)."""
    user = session.query(User).filter(User.id == emp_id).first()
    if not user:
        return "❌ Сотрудник не найден в базе.", False

    if not user.bitrix_id:
        return (f"❌ У сотрудника {user.full_name} нет Bitrix ID — такой заказ "
                "не попадёт в выгрузку поставщику.\n\n"
                "Обновите сотрудников в Битрикс24 и попробуйте снова."), False

    existing = get_order_for_date(emp_id, target_date, session)
    if existing:
        return (f"ℹ️ У {user.full_name} уже есть заказ на "
                f"{target_date.strftime('%d.%m')} — {existing.quantity} порц. "
                "Дубликат не создаём."), False

    order, err = create_order(emp_id, target_date, session,
                              quantity=quantity, is_for_inspector=is_for_inspector,
                              source=order_source(SOURCE_BITRIX24, is_admin=True))
    if err:
        return f"❌ {err}", False

    session.commit()

    if is_for_inspector:
        text = (f"✅ Заказ для инспектора оформлен — "
                f"{_admin_date_label(target_date)}, {quantity} порц.\n"
                f"Организатор: {user.full_name}\n"
                "⚠️ Расходы компании: в Битрикс24 заказ уйдёт на инспектора.")
    else:
        text = (f"✅ Заказ оформлен — {_admin_date_label(target_date)}, {quantity} порц.\n"
                f"Сотрудник: {user.full_name}")
    return text, True


async def _handle_admin_order(dialog_id, from_user_id, raw, state, step):
    """Админский заказ за сотрудника / для инспектора.

    Возвращает список сообщений или None, если текст к потоку не относится.
    """
    if step != STEP_ADMIN_ORDER and raw != "заказать за сотрудника":
        return None

    kind = state.get(S_KIND)
    stage = state.get(S_STAGE, STAGE_TYPE)

    # ---- Старт ----
    if raw == "заказать за сотрудника":
        _state[dialog_id] = {S_STEP: STEP_ADMIN_ORDER, S_STAGE: STAGE_TYPE}
        return [_msg("Что оформляем?", keyboard=_admin_order_type_kb(), replace=True)]

    # ---- Тип заказа ----
    if raw in ("админ тип сотруднику", "админ тип инспектору"):
        kind = "normal" if raw == "админ тип сотруднику" else "inspector"
        _state[dialog_id] = {S_STEP: STEP_ADMIN_ORDER, S_KIND: kind, S_STAGE: STAGE_SEARCH}
        if kind == "inspector":
            prompt = ("Введите ФИО сотрудника-организатора заказа инспектору "
                      "(или его Bitrix ID).\n\n"
                      "Этот сотрудник будет указан заказчиком в Битрикс24.")
        else:
            prompt = ("Введите ФИО сотрудника, которому оформляется обед "
                      "(или его Bitrix ID).")
        return [_msg(prompt, replace=True)]

    # ---- Сотрудник из списка совпадений ----
    if raw.startswith("админ сотрудник "):
        try:
            emp_id = int(raw.split("админ сотрудник ", 1)[1].strip())
        except ValueError:
            return [_msg("Некорректный выбор сотрудника.",
                         keyboard=_admin_order_type_kb(), replace=True)]
        emp = await _run_sync(_fetch_employee, emp_id)
        if not emp:
            return [_msg("❌ Сотрудник не найден в базе.", replace=True)]
        if not emp.get("bitrix_id"):
            return [_msg(f"❌ У сотрудника {emp['full_name']} нет Bitrix ID — такой заказ "
                         "не попадёт в выгрузку поставщику.\n\n"
                         "Обновите сотрудников в Битрикс24 и попробуйте снова.",
                         replace=True)]
        _state[dialog_id] = {S_STEP: STEP_ADMIN_ORDER, S_KIND: kind,
                             S_EMP: emp["id"], S_STAGE: STAGE_DATE}
        return [_msg(_admin_date_prompt(kind, emp),
                     keyboard=_admin_order_dates_kb(), replace=True)]

    # ---- Дата ----
    if raw.startswith("админ дата "):
        try:
            target_date = datetime.strptime(
                raw.split("админ дата ", 1)[1].strip(), "%Y-%m-%d").date()
        except ValueError:
            return [_msg("Некорректная дата.",
                         keyboard=_admin_order_dates_kb(), replace=True)]
        if not admin_can_order_date(target_date):
            return [_msg(f"⏳ На {target_date.strftime('%d.%m')} заказ уже нельзя оформить.",
                         keyboard=_admin_order_dates_kb(), replace=True)]
        _state[dialog_id] = {S_STEP: STEP_ADMIN_ORDER, S_KIND: kind,
                             S_EMP: state.get(S_EMP), S_DATE: target_date.isoformat(),
                             S_STAGE: STAGE_QTY}
        return [_msg("Сколько порций заказать?",
                     keyboard=_admin_order_qty_kb(), replace=True)]

    # ---- Количество ----
    if raw.startswith("админ количество "):
        try:
            qty = int(raw.split("админ количество ", 1)[1].strip())
        except ValueError:
            return [_msg("Некорректное количество.",
                         keyboard=_admin_order_qty_kb(), replace=True)]
        if qty < 1 or qty > TIME_CONFIG.MAX_PORTIONS:
            return [_msg(f"Количество порций — от 1 до {TIME_CONFIG.MAX_PORTIONS}.",
                         keyboard=_admin_order_qty_kb(), replace=True)]
        target_date = _parse_iso_date(state.get(S_DATE))
        emp = await _run_sync(_fetch_employee, state.get(S_EMP)) if state.get(S_EMP) else None
        if not target_date or not emp:
            return [_msg("❌ Данные заказа не найдены. Начните заново.",
                         keyboard=_admin_order_type_kb(), replace=True)]
        _state[dialog_id] = {S_STEP: STEP_ADMIN_ORDER, S_KIND: kind,
                             S_EMP: state.get(S_EMP), S_DATE: target_date.isoformat(),
                             S_QTY: qty, S_STAGE: STAGE_CONFIRM}
        return [_msg(_admin_confirm_text(kind, emp, target_date, qty),
                     keyboard=_admin_order_confirm_kb(), replace=True)]

    # ---- Создание заказа ----
    if raw == "админ создать":
        target_date = _parse_iso_date(state.get(S_DATE))
        emp_id = state.get(S_EMP)
        qty = int(state.get(S_QTY, 1))
        if not target_date or not emp_id:
            _state.pop(dialog_id, None)
            return [_msg("❌ Данные заказа не найдены. Начните заново.",
                         keyboard=_admin_order_type_kb(), replace=True)]
        if not admin_can_order_date(target_date):
            return [_msg(f"⏳ На {target_date.strftime('%d.%m')} заказ уже нельзя оформить.",
                         keyboard=_admin_order_dates_kb(), replace=True)]
        text, ok = await _run_sync(_admin_create_order, emp_id, target_date, qty,
                                   kind == "inspector")
        _state.pop(dialog_id, None)
        logger.info(
            "[B24Bot] ADMIN %s: заказ за сотрудника %s — %s, порций=%s, инспектор=%s (%s)",
            from_user_id, emp_id, target_date.isoformat(), qty,
            kind == "inspector", "оформлен" if ok else "не оформлен",
        )
        return [_msg(text, keyboard=_main_kb("admin"), replace=True)]

    # ---- Свободный текст: поиск сотрудника ----
    if stage == STAGE_SEARCH:
        # Команда бота — это не поисковый запрос: отдаём её обычной маршрутизации
        if (raw in _BOT_COMMANDS
                or re.match(r'^(день \d+|отменить \d{2}\.\d{2}|выбрать локацию .+)$', raw)):
            _state.pop(dialog_id, None)
            return None

        employees = await _run_sync(_find_employees, raw)
        if not employees:
            return [_msg(f"❌ По запросу «{raw}» сотрудник не найден.\n\n"
                         "Проверьте ФИО или введите Bitrix ID.", replace=True)]
        if len(employees) == 1:
            emp = employees[0]
            if not emp.get("bitrix_id"):
                return [_msg(f"❌ У сотрудника {emp['full_name']} нет Bitrix ID — такой заказ "
                             "не попадёт в выгрузку поставщику.\n\n"
                             "Обновите сотрудников в Битрикс24 и попробуйте снова.",
                             replace=True)]
            _state[dialog_id] = {S_STEP: STEP_ADMIN_ORDER, S_KIND: kind,
                                 S_EMP: emp["id"], S_STAGE: STAGE_DATE}
            return [_msg(_admin_date_prompt(kind, emp),
                         keyboard=_admin_order_dates_kb(), replace=True)]
        rows = [[_btn(_admin_employee_label(e), f"админ сотрудник {e['id']}", "#3b7abf")]
                for e in employees]
        rows.append([_btn("🏠 Главное меню", "главное меню", "#555")])
        return [_msg(f"Найдено сотрудников: {len(employees)}. Выберите нужного:",
                     keyboard=rows, replace=True)]

    # ---- Прочее: подсказываем текущий шаг ----
    if stage == STAGE_TYPE:
        return [_msg("Выберите тип заказа:", keyboard=_admin_order_type_kb(), replace=True)]
    if stage == STAGE_DATE:
        return [_msg("Выберите дату обеда:", keyboard=_admin_order_dates_kb(), replace=True)]
    if stage == STAGE_QTY:
        return [_msg("Сколько порций заказать?", keyboard=_admin_order_qty_kb(), replace=True)]
    return [_msg("Нажмите «✅ Оформить заказ» или вернитесь в главное меню.",
                 keyboard=_admin_order_confirm_kb(), replace=True)]


# ------------------------------------------------------------------
# Employee message handler
# ------------------------------------------------------------------

async def _handle_employee(
    dialog_id: str,
    from_user_id: int,
    raw: str,
    state: dict,
    step: str,
    role: str = "employee",
) -> list[dict]:
    try:
        return await _handle_employee_inner(dialog_id, from_user_id, raw, state, step, role)
    except Exception as e:
        logger.error(f"[B24Bot] _handle_employee error raw='{raw}' step='{step}': {e}", exc_info=True)
        return [_msg(f"❌ Ошибка: {e}", keyboard=_main_kb(role))]


async def _handle_employee_inner(
    dialog_id: str,
    from_user_id: int,
    raw: str,
    state: dict,
    step: str,
    role: str = "employee",
) -> list[dict]:
    main_kb = _main_kb(role)

    user_db_id = await _run_sync(_fetch_user_db_id, from_user_id)
    if not user_db_id:
        return [_msg("❌ Вы не найдены в базе данных. Обратитесь к администратору.",
                     keyboard=main_kb)]

    # ---- Уведомления ----
    if raw == "уведомления":
        enabled = await _run_sync(_get_notifications_state, user_db_id)
        state_text = "[B]включены[/B] 🔔" if enabled else "[B]отключены[/B] 🔕"
        return [_msg(f"Напоминания о заказе {state_text}",
                     keyboard=_notifications_kb(enabled), replace=True)]

    if raw == "уведомления отключить":
        await _run_sync(_set_notifications, user_db_id, False)
        return [_msg("🔕 Напоминания отключены.", keyboard=_notifications_kb(False), replace=True)]

    if raw == "уведомления включить":
        await _run_sync(_set_notifications, user_db_id, True)
        return [_msg("🔔 Напоминания включены.", keyboard=_notifications_kb(True), replace=True)]

    # ---- Выбор локации ----
    if step == STEP_LOCATION and raw.startswith("выбрать локацию "):
        location_input = raw.replace("выбрать локацию ", "").strip()
        location = next(
            (loc for loc in CONFIG.locations if loc.lower() == location_input), None
        )
        if not location:
            return [_msg("❌ Выберите объект из списка:", keyboard=_location_kb(), replace=True)]
        from services.user_service import set_user_location
        user = db.session.query(User).filter(User.id == user_db_id).first()
        if user:
            set_user_location(user, location)
            db.session.commit()
        pending = state.get(S_LOCATION_PENDING)
        _state.pop(dialog_id, None)
        if pending and pending.get("action") == "quick_order":
            result = await _run_sync(_do_create_order_db, user_db_id, pending["day_offset"])
            return [_msg(f"📍 Объект: {location}\n\n{result}", keyboard=main_kb, replace=True)]
        if pending and pending.get("action") == "order_from_menu":
            day_offset = pending["day_offset"]
            result = await _run_sync(_do_create_order_db, user_db_id, day_offset)
            _state[dialog_id] = {S_STEP: STEP_ORDER_VIEW, S_DAY: day_offset}
            menu_text, order, target_date, can_modify = await _run_sync(
                _fetch_order_view, user_db_id, day_offset)
            text = f"{menu_text}\n\n📍 Объект: {location}\n\n{result}"
            text += _order_status_text(order)
            return [_msg(text, keyboard=_order_view_kb_from(order, can_modify, user_db_id), replace=True)]
        if pending and pending.get("action") == "order_day":
            day_offset = pending["day_offset"]
            result = await _run_sync(_do_create_order_db, user_db_id, day_offset)
            _state[dialog_id] = {S_STEP: STEP_ORDER_VIEW, S_DAY: day_offset}
            menu_text, order, target_date, can_modify = await _run_sync(
                _fetch_order_view, user_db_id, day_offset)
            has_order = order is not None
            text = f"{menu_text}\n\n📍 Объект: {location}\n\n{result}"
            text += _order_status_text(order if has_order else None)
            return [_msg(text, keyboard=_order_view_kb_from(order if has_order else None, can_modify, user_db_id), replace=True)]
        return [_msg(f"📍 Объект установлен: {location}", keyboard=main_kb, replace=True)]

    # ---- Быстрый заказ ----
    if raw == "быстрый заказ":
        # У нового поставщика заказ на сегодня не принимается — быстрый заказ
        # оформляется на ближайший день, чьё окно заказа ещё открыто.
        today = datetime.now(TIME_CONFIG.TIMEZONE).date()
        if is_new_supplier_date(today):
            target_date = next_orderable_date(today, CONFIG.holidays)
        else:
            target_date = today
        quick_offset = workday_offset_for_date(target_date, today, CONFIG.holidays)
        prompt = await _check_location_or_prompt(
            dialog_id, from_user_id, user_db_id,
            {"action": "quick_order", "day_offset": quick_offset})
        if prompt:
            return prompt
        result = await _run_sync(_do_create_order_db, user_db_id, quick_offset)
        _state.pop(dialog_id, None)
        return [_msg(result, keyboard=main_kb, replace=True)]

    # ---- Заказать инспектору без выбранного дня (кнопка из напоминания) ----
    if raw == "заказать инспектору" and step not in (STEP_ORDER_VIEW, STEP_SELECT_DAY):
        if not _can_order_for_inspector(user_db_id):
            return [_msg("❌ У вас нет прав для заказа инспектору.", keyboard=main_kb, replace=True)]
        today = datetime.now(TIME_CONFIG.TIMEZONE).date()
        if is_new_supplier_date(today):
            target_date = next_orderable_date(today, CONFIG.holidays)
        else:
            target_date = today
        inspector_offset = workday_offset_for_date(target_date, today, CONFIG.holidays)
        result = await _run_sync(_do_create_inspector_order_db, user_db_id, inspector_offset)
        _state.pop(dialog_id, None)
        return [_msg(result, keyboard=main_kb, replace=True)]

    # ---- Меню на сегодня ----
    if raw == "меню на сегодня":
        day_offset = 0
        _state[dialog_id] = {S_STEP: STEP_ORDER_VIEW, S_DAY: day_offset}
        menu_text, order, target_date, can_modify = await _run_sync(
            _fetch_order_view, user_db_id, day_offset)
        status = _order_status_text(order)
        if not CONFIG.are_orders_accepted_now():
            status += f"\n{CONFIG.get_orders_status_message()}"
        elif not can_modify and not _is_holiday(target_date):
            # Для праздника объяснение уже есть в самом тексте дня.
            status += f"\n{order_deadline_message(target_date)}"
        return [_msg(f"{menu_text}{status}",
                     keyboard=_order_view_kb_from(order, can_modify, user_db_id), replace=True)]

    # ---- Меню на неделю / Меню (обратная совместимость) ----
    if raw in ("меню на неделю", "меню"):
        week = get_week_menus(CONFIG)
        # Неделя собрана из РАБОЧИХ дней: выходные и праздники в неё не
        # попадают, поэтому во время каникул сразу видны 11 и 12 января,
        # а не пустое меню.
        days = [d for d in week if not d["is_weekend"]]
        if not days:
            return [_msg("Меню на текущую неделю отсутствует.", keyboard=main_kb, replace=True)]
        day_statuses = await _run_sync(_fetch_week_order_status, user_db_id, days)
        _state.pop(dialog_id, None)
        messages = []
        for i, st in enumerate(day_statuses):
            text = st["menu_text"]
            if st["has_order"]:
                text += f"\n\n[B]🛒 Заказано: {st['qty']} порц.[/B]"
            elif not st["can_modify"] and not st["is_holiday"]:
                # Для праздника объяснение уже есть в самом тексте дня.
                text += f"\n\n{order_deadline_message(st['target_date'])}"
            kb_rows = _week_day_order_kb(st["offset"], st["has_order"], st["can_modify"], st["qty"],
                                         user_db_id=user_db_id,
                                         is_for_inspector=st.get("is_for_inspector", False))
            if i == len(day_statuses) - 1:
                kb_rows = kb_rows + [[_btn("🏠 Главное меню", "главное меню", "#555")]]
            messages.append(_msg(text, keyboard=kb_rows if kb_rows else None))
        return messages

    # ---- Прямые действия из недельного меню: "заказать/добавить/убрать/отменить день N", "инспектор день N" ----
    _direct_match = re.match(r'^(заказать|добавить|убрать|отменить|инспектор) день (\d+)$', raw)
    if _direct_match:
        action     = _direct_match.group(1)
        day_offset = int(_direct_match.group(2))
        return await _handle_direct_day_action(dialog_id, from_user_id, user_db_id, action, day_offset, role)

    # ---- Заказать ----
    if raw == "заказать":
        _state[dialog_id] = {S_STEP: STEP_SELECT_DAY}
        return [_msg("Выберите день:", keyboard=_build_select_day_kb(), replace=True)]

    # Day selection: "день N"
    _day_match = re.match(r'^день (\d+)$', raw)
    if _day_match or step in (STEP_SELECT_DAY, STEP_ORDER_VIEW):
        if _day_match:
            day_offset = int(_day_match.group(1))
            _state[dialog_id] = {S_STEP: STEP_ORDER_VIEW, S_DAY: day_offset}
        else:
            day_offset = state.get(S_DAY, 0)

        if step == STEP_ORDER_VIEW:
            if raw == "заказать порцию":
                prompt = await _check_location_or_prompt(
                    dialog_id, from_user_id, user_db_id,
                    {"action": "order_from_menu", "day_offset": day_offset})
                if prompt:
                    return prompt
                result = await _run_sync(_do_create_order_db, user_db_id, day_offset)
                menu_text, order, target_date, can_modify = await _run_sync(
                    _fetch_order_view, user_db_id, day_offset)
                text = f"{menu_text}\n\n{result}"
                text += _order_status_text(order)
                return [_msg(text, keyboard=_order_view_kb_from(order, can_modify, user_db_id), replace=True)]

            if raw == "заказать инспектору":
                result = await _run_sync(_do_create_inspector_order_db, user_db_id, day_offset)
                menu_text, order, target_date, can_modify = await _run_sync(
                    _fetch_order_view, user_db_id, day_offset)
                text = f"{menu_text}\n\n{result}"
                text += _order_status_text(order)
                return [_msg(text, keyboard=_order_view_kb_from(order, can_modify, user_db_id), replace=True)]

            if raw == "добавить порцию":
                result = await _run_sync(_do_modify_qty_db, user_db_id, day_offset, +1)
                menu_text, order, target_date, can_modify = await _run_sync(
                    _fetch_order_view, user_db_id, day_offset)
                has_order = order is not None and not order.is_cancelled
                text = f"{menu_text}\n\n{result}"
                text += _order_status_text(order if has_order else None)
                return [_msg(text, keyboard=_order_view_kb_from(order if has_order else None, can_modify, user_db_id), replace=True)]

            if raw == "убрать порцию":
                result = await _run_sync(_do_modify_qty_db, user_db_id, day_offset, -1)
                menu_text, order, target_date, can_modify = await _run_sync(
                    _fetch_order_view, user_db_id, day_offset)
                has_order = order is not None and not order.is_cancelled
                text = f"{menu_text}\n\n{result}"
                text += _order_status_text(order if has_order else None)
                return [_msg(text, keyboard=_order_view_kb_from(order if has_order else None, can_modify, user_db_id), replace=True)]

            if raw == "отменить заказ":
                menu, day_name, target_date = get_menu_for_day(day_offset, CONFIG)
                result = await _run_sync(_do_cancel_order_db, user_db_id, target_date)
                menu_text, order, target_date, can_modify = await _run_sync(
                    _fetch_order_view, user_db_id, day_offset)
                text = f"{menu_text}\n\n{result}"
                return [_msg(text, keyboard=_order_view_kb(False, can_modify, user_db_id), replace=True)]

        menu_text, order, target_date, can_modify = await _run_sync(
            _fetch_order_view, user_db_id, day_offset)
        status = _order_status_text(order)
        if not CONFIG.are_orders_accepted_now():
            status += f"\n{CONFIG.get_orders_status_message()}"
        elif not can_modify and not _is_holiday(target_date):
            # Для праздника объяснение уже есть в самом тексте дня.
            status += f"\n{order_deadline_message(target_date)}"
        return [_msg(f"{menu_text}{status}",
                     keyboard=_order_view_kb_from(order, can_modify, user_db_id), replace=True)]

    # ---- Мои заказы ----
    if raw == "мои заказы":
        orders = await _run_sync(_fetch_active_orders, user_db_id)
        if not orders:
            _state.pop(dialog_id, None)
            return [_msg("У вас нет активных заказов.", keyboard=main_kb, replace=True)]
        _state[dialog_id] = {S_STEP: STEP_MY_ORDERS}
        lines = ["[B]Ваши активные заказы:[/B]"]
        for o in orders:
            lines.append(f"• {o.target_date.strftime('%d.%m')} — {o.quantity} порц.")
        return [_msg("\n".join(lines), keyboard=_my_orders_kb(orders), replace=True)]

    # ---- Статистика за месяц: выбор периода ----
    if raw == "статистика за месяц":
        _state[dialog_id] = {S_STEP: STEP_STATS}
        return [_msg("Выберите период:", keyboard=KB_STATS_PERIOD, replace=True)]

    # ---- Статистика: показать результат ----
    if raw in ("статистика текущий месяц", "статистика прошлый месяц"):
        now_local = datetime.now(TIME_CONFIG.TIMEZONE)
        month_names = {
            1: "Январь", 2: "Февраль", 3: "Март", 4: "Апрель",
            5: "Май", 6: "Июнь", 7: "Июль", 8: "Август",
            9: "Сентябрь", 10: "Октябрь", 11: "Ноябрь", 12: "Декабрь",
        }
        if raw == "статистика текущий месяц":
            start_date = now_local.replace(day=1).date()
            end_date   = now_local.date()
            label = f"{month_names[now_local.month]} {now_local.year}"
        else:
            first_this = now_local.replace(day=1)
            last_prev  = (first_this - timedelta(days=1))
            start_date = last_prev.replace(day=1).date()
            end_date   = last_prev.date()
            label = f"{month_names[last_prev.month]} {last_prev.year}"
        stats = await _run_sync(
            lambda session: get_user_monthly_stats(user_db_id, start_date, end_date, session))
        text = (
            f"[B]📊 Статистика за {label}:[/B]\n\n"
            f"🍽 Всего обедов: {stats['total']}\n"
            f"✅ Выполненные: {stats['completed']}\n"
            f"⏳ Предстоящие: {stats['upcoming']}"
        )
        _state.pop(dialog_id, None)
        return [_msg(text, keyboard=main_kb, replace=True)]

    # Cancel by date: "отменить DD.MM"
    _cancel_match = re.match(r'^отменить (\d{2}\.\d{2})$', raw)
    if step == STEP_MY_ORDERS and _cancel_match:
        date_part = _cancel_match.group(1)
        year = datetime.now(TIME_CONFIG.TIMEZONE).year
        try:
            target_date = datetime.strptime(f"{date_part}.{year}", "%d.%m.%Y").date()
        except ValueError:
            return [_msg("❌ Не удалось распознать дату.", keyboard=main_kb)]

        result = await _run_sync(_do_cancel_order_db, user_db_id, target_date)
        orders = await _run_sync(_fetch_active_orders, user_db_id)
        if not orders:
            _state.pop(dialog_id, None)
            return [_msg(f"{result}\n\nАктивных заказов больше нет.", keyboard=main_kb)]
        _state[dialog_id] = {S_STEP: STEP_MY_ORDERS}
        lines = [result, "", "[B]Ваши активные заказы:[/B]"]
        for o in orders:
            lines.append(f"• {o.target_date.strftime('%d.%m')} — {o.quantity} порц.")
        return [_msg("\n".join(lines), keyboard=_my_orders_kb(orders), replace=True)]

    return [_msg(_help_text(role), keyboard=main_kb)]


async def _handle_direct_day_action(
    dialog_id: str,
    from_user_id: int,
    user_db_id: int,
    action: str,
    day_offset: int,
    role: str,
) -> list[dict]:
    main_kb = _main_kb(role)
    if action == "заказать":
        prompt = await _check_location_or_prompt(
            dialog_id, from_user_id, user_db_id,
            {"action": "order_day", "day_offset": day_offset})
        if prompt:
            return prompt
        result = await _run_sync(_do_create_order_db, user_db_id, day_offset)
    elif action == "инспектор":
        result = await _run_sync(_do_create_inspector_order_db, user_db_id, day_offset)
    elif action == "добавить":
        result = await _run_sync(_do_modify_qty_db, user_db_id, day_offset, +1)
    elif action == "убрать":
        result = await _run_sync(_do_modify_qty_db, user_db_id, day_offset, -1)
    else:  # отменить
        _, _, target_date = get_menu_for_day(day_offset, CONFIG)
        result = await _run_sync(_do_cancel_order_db, user_db_id, target_date)

    _state[dialog_id] = {S_STEP: STEP_ORDER_VIEW, S_DAY: day_offset}
    menu_text, order, target_date, can_modify = await _run_sync(
        _fetch_order_view, user_db_id, day_offset)
    has_order = order is not None
    text = f"{menu_text}\n\n{result}"
    text += _order_status_text(order if has_order else None)
    return [_msg(text, keyboard=_order_view_kb_from(order if has_order else None, can_modify, user_db_id), replace=True)]
