# ##handlers/cron_jobs.py
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from database import db
from config import CONFIG
from datetime import datetime, timedelta
import logging
from telegram.ext import Application
from models import User, Order
from sqlalchemy import text
from bitrix.sync import BitrixSync
from time_config import TIME_CONFIG
from services.time_service import next_working_day, is_new_supplier_date, workday_offset_for_date
from services.menu_service import DAYS_RU
from backup_manager import backup_manager

logger = logging.getLogger(__name__)

class CronManager:
    async def close(self):
        """Корректное закрытие CronManager"""
        try:
            # Закрываем BitrixSync если он есть
            if hasattr(self, 'bitrix_sync') and self.bitrix_sync:
                await self.bitrix_sync.close()
                logger.info("✅ BitrixSync в CronManager закрыт")

            # Останавливаем планировщик
            if hasattr(self, 'scheduler') and self.scheduler and self.scheduler.running:
                self.scheduler.shutdown()
                logger.info("✅ Планировщик CronManager остановлен")
        except Exception as e:
            logger.error(f"❌ Ошибка закрытия CronManager: {e}")

    def __init__(self, application: Application):
        self.application = application
        self.scheduler = AsyncIOScheduler(timezone=TIME_CONFIG.TIMEZONE)
        self._calendar_cache: dict = {}  # Кэш производственного календаря

        from bitrix24_bot.client import BitrixBotClient
        self._b24_client = BitrixBotClient.from_env()

    async def is_workday(self, date: datetime) -> bool:
        """Проверяет, является ли день рабочим (включая производственный календарь РФ)"""
        # Стандартные выходные (сб, вс)
        if date.weekday() in TIME_CONFIG.WEEKEND_DAYS:
            return False
        # Ручной список праздников из БД
        if date.strftime("%Y-%m-%d") in CONFIG.holidays:
            return False
        # Производственный календарь РФ (переносы, официальные выходные)
        return await self._check_production_calendar(date)

    async def _check_production_calendar(self, date: datetime) -> bool:
        """Проверяет производственный календарь через isdayoff.ru.
        Возвращает True если день рабочий, False если выходной."""
        date_key = date.strftime("%Y%m%d")

        if date_key in self._calendar_cache:
            return self._calendar_cache[date_key]

        try:
            import httpx
            # trust_env=False — идём напрямую: isdayoff.ru российский сервис,
            # прокси ему не нужен. Через прокси проверка падала при его
            # недоступности, и праздник принимался за рабочий день.
            async with httpx.AsyncClient(timeout=5.0, trust_env=False) as client:
                response = await client.get(f"https://isdayoff.ru/{date_key}")
                if response.status_code == 200:
                    result = response.text.strip()
                    if result == '1':
                        is_work = False  # Выходной/праздник по производственному календарю
                        logger.info(f"📅 Производственный календарь: {date_key} — выходной день")
                    else:
                        is_work = True  # '0' — рабочий, '100'/'101' — неизвестно, считаем рабочим
                    self._calendar_cache[date_key] = is_work
                    return is_work
        except Exception as e:
            logger.warning(f"⚠️ Не удалось проверить производственный календарь для {date_key}: {e}")

        # Если API недоступен — считаем рабочим днём
        return True

    async def setup(self):
        """Инициализация cron-задач в боевом режиме"""
        logger.info(f"Начало настройки cron задач в {datetime.now(TIME_CONFIG.TIMEZONE)}")
        self._add_production_jobs()
        self.scheduler.start()
        logger.info(f"Cron задачи настроены в боевом режиме в {datetime.now(TIME_CONFIG.TIMEZONE)}")

        # Логируем информацию о настроенных задачах
        logger.info("Созданные расписания:")
        logger.info(f"  Напоминания: {TIME_CONFIG.MORNING_REMINDER_TIME.strftime('%H:%M')} (Пн-Пт)")
        logger.info(
            f"  Отчеты: {TIME_CONFIG.TODAY_REPORTS_TIME.strftime('%H:%M')} (на сегодня) "
            f"и {TIME_CONFIG.TOMORROW_REPORTS_TIME.strftime('%H:%M')} (на завтра) (Пн-Пт)"
        )
        logger.info(f"  Бух.отчет: {TIME_CONFIG.ACCOUNTING_REPORT_TIME.strftime('%H:%M')} (28-31 числа)")
        logger.info(f"  Синхронизация: {TIME_CONFIG.SYNC_EMPLOYEES_TIME.strftime('%H:%M')} (Пн-Пт)")
        logger.info(f"  Бекап: 03:00 (каждый день)")

    def _add_production_jobs(self):
        """Боевые задачи по расписанию"""
        logger.info(f"🕒 Настройка задач планировщика в {datetime.now(TIME_CONFIG.TIMEZONE)}")

        # Получаем рабочие дни в формате APScheduler
        work_days_cron = self._get_cron_days(TIME_CONFIG.WORK_DAYS)

        # Утренние напоминания
        self.scheduler.add_job(
            self._morning_reminder,
            'cron',
            minute=TIME_CONFIG.MORNING_REMINDER_TIME.minute,
            hour=TIME_CONFIG.MORNING_REMINDER_TIME.hour,
            day_of_week=work_days_cron,
            second=0
        )
        logger.info(f"📅 Напоминания: {TIME_CONFIG.MORNING_REMINDER_TIME.strftime('%H:%M')} (Пн-Пт)")

        # Отчёт на сегодня — в день обеда, срез полный (заказ сделан накануне)
        self.scheduler.add_job(
            self._today_reports,
            'cron',
            minute=TIME_CONFIG.TODAY_REPORTS_TIME.minute,
            hour=TIME_CONFIG.TODAY_REPORTS_TIME.hour,
            day_of_week=work_days_cron,
            second=0
        )
        logger.info(
            f"📊 Отчёт на сегодня: {TIME_CONFIG.TODAY_REPORTS_TIME.strftime('%H:%M')} (Пн-Пт)"
        )

        # Отчёт на следующий рабочий день — после закрытия окна заказов в 15:00
        self.scheduler.add_job(
            self._next_day_reports,
            'cron',
            minute=TIME_CONFIG.TOMORROW_REPORTS_TIME.minute,
            hour=TIME_CONFIG.TOMORROW_REPORTS_TIME.hour,
            day_of_week=work_days_cron,
            second=0
        )
        logger.info(
            f"📊 Отчёт на завтра: {TIME_CONFIG.TOMORROW_REPORTS_TIME.strftime('%H:%M')} (Пн-Пт)"
        )

        # Бухгалтерский отчет (в последние дни месяца)
        self.scheduler.add_job(
            self._accounting_report,
            'cron',
            minute=TIME_CONFIG.ACCOUNTING_REPORT_TIME.minute,
            hour=TIME_CONFIG.ACCOUNTING_REPORT_TIME.hour,
            day='28-31',
            second=0
        )
        logger.info(f"💰 Бух.отчет: {TIME_CONFIG.ACCOUNTING_REPORT_TIME.strftime('%H:%M')} (28-31 числа)")

        # Синхронизация сотрудников
        self.scheduler.add_job(
            self._sync_employees,
            'cron',
            minute=TIME_CONFIG.SYNC_EMPLOYEES_TIME.minute,
            hour=TIME_CONFIG.SYNC_EMPLOYEES_TIME.hour,
            day_of_week=work_days_cron,
            second=0
        )
        logger.info(f"🔄 Синхронизация: {TIME_CONFIG.SYNC_EMPLOYEES_TIME.strftime('%H:%M')} (Пн-Пт)")

        # Автоматическое резервное копирование (каждую ночь в 03:00)
        self.scheduler.add_job(
            self._create_backup,
            'cron',
            hour=3,
            minute=0,
            second=0
        )
        logger.info("📦 Бекап БД: 03:00 (каждый день)")

    def _get_cron_days(self, days_list):
        """Конвертирует список дней в формат APScheduler"""
        # days_list: [0,1,2,3,4] -> 'mon,tue,wed,thu,fri'
        day_names = ['mon', 'tue', 'wed', 'thu', 'fri', 'sat', 'sun']
        return ','.join([day_names[day] for day in days_list])

    async def _morning_reminder(self):
        """Утренние напоминания пользователям без заказов на сегодня"""
        # Если приём заказов выключен админом — напоминать бессмысленно:
        # пользователь всё равно не сможет заказать.
        if not CONFIG.are_orders_accepted_now():
            logger.info("Напоминания пропущены: приём заказов отключён администратором")
            return

        if await self.is_workday(datetime.now(CONFIG.timezone)):
            now = datetime.now(CONFIG.timezone)
            # Напоминаем про заказ на ближайший рабочий день (завтра или понедельник):
            # новый поставщик принимает заявки заранее, на сегодня заказ уже нельзя.
            target = next_working_day(now.date(), CONFIG.holidays)
            target_iso = target.isoformat()
            logger.info(f"Запуск напоминаний в {now} для даты {target_iso}")

            with db.get_session() as session:
                # Сначала проверим общее количество подходящих пользователей
                total_users = session.query(User).filter(
                    User.is_verified == True,
                    User.is_deleted == False,
                    User.notifications_enabled == True,
                    User.is_employee == True
                ).count()
                logger.info(f"Всего подходящих пользователей: {total_users}")

                # Проверим количество пользователей с заказами на целевой день
                users_with_orders = session.query(User).join(
                    Order, User.id == Order.user_id
                ).filter(
                    Order.target_date == target_iso,
                    Order.is_cancelled == False,
                    Order.is_active == True,
                    Order.quantity > 0
                ).distinct().count()
                logger.info(f"Пользователей с заказами на {target_iso}: {users_with_orders}")

                # Основной запрос — получаем telegram_id, max_id, vk_id и bitrix_id
                users_without_orders = session.execute(text("""
                    SELECT u.telegram_id, u.max_id, u.vk_id, u.bitrix_id,
                           EXISTS (SELECT 1 FROM orders o2 WHERE o2.user_id = u.id) AS has_any_order
                    FROM users u
                    WHERE u.is_verified = TRUE
                    AND u.is_deleted = FALSE
                    AND u.notifications_enabled = TRUE
                    AND u.is_employee = TRUE
                    AND NOT EXISTS (
                        SELECT 1
                        FROM orders o
                        WHERE o.user_id = u.id
                        AND o.target_date = :target_date
                        AND o.is_cancelled = FALSE
                        AND o.is_active = TRUE
                        AND o.quantity > 0
                    )
                """), {'target_date': target_iso}).fetchall()

                logger.info(f"Найдено {len(users_without_orders)} пользователей без заказов")

                # Дополнительная отладочная информация
                if len(users_without_orders) == 0 and total_users > 0 and users_with_orders < total_users:
                    logger.warning("""
                        ВНИМАНИЕ: Найдено 0 пользователей без заказов, но:
                        - Всего подходящих пользователей: %d
                        - С заказами на сегодня: %d
                        Проверьте данные в БД!
                    """, total_users, users_with_orders)

                if is_new_supplier_date(now.date()):
                    day_label = f"{target.strftime('%d.%m')} ({DAYS_RU[target.weekday()].lower()})"
                    deadline_text = TIME_CONFIG.ADVANCE_ORDER_DEADLINE.strftime('%H:%M')
                    reminder_text = (
                        "⏰ <b>Не забудьте заказать обед!</b> 🍽\n\n"
                        f"Заказ на {day_label} принимается до {deadline_text}.\n\n"
                        "Чтобы отключить напоминания отправьте: /notifications_off"
                    )
                    reminder_plain = (
                        "⏰ Не забудьте заказать обед! 🍽\n\n"
                        f"Заказ на {day_label} принимается до {deadline_text}."
                    )
                else:
                    reminder_text = (
                        "⏰ <b>Не забудьте заказать обед!</b> 🍽\n\n"
                        "Прием заказов открыт до 9:30.\n\n"
                        "Чтобы отключить напоминания отправьте: /notifications_off"
                    )
                    reminder_plain = (
                        "⏰ Не забудьте заказать обед! 🍽\n\n"
                        "Прием заказов открыт до 9:30."
                    )

                for user in users_without_orders:
                    telegram_id, max_id, vk_id, bitrix_id, has_any_order = (
                        user[0], user[1], user[2], user[3], user[4]
                    )
                    # Смещение до целевого дня напоминания в РАБОЧИХ днях
                    # (иначе кнопка «Заказать» вела бы на выходной/праздник)
                    day_offset = workday_offset_for_date(target, now.date(), CONFIG.holidays)
                    can_inspector = bool(
                        bitrix_id and bitrix_id in CONFIG.inspector_allowed_bitrix_ids
                    )

                    # Send via Telegram (с инлайн-кнопками)
                    if telegram_id:
                        try:
                            from telegram import InlineKeyboardButton, InlineKeyboardMarkup
                            tg_kb_rows = [
                                [InlineKeyboardButton("✅ Заказать", callback_data=f"order_{day_offset}")],
                            ]
                            if can_inspector:
                                tg_kb_rows.append([
                                    InlineKeyboardButton("🕵️ Заказать инспектору",
                                                         callback_data=f"inspector_{day_offset}")
                                ])
                            tg_kb_rows.append([
                                InlineKeyboardButton("🔕 Отключить напоминания", callback_data="notif_off")
                            ])
                            await self.application.bot.send_message(
                                chat_id=telegram_id,
                                text=reminder_text,
                                parse_mode="HTML",
                                reply_markup=InlineKeyboardMarkup(tg_kb_rows),
                            )
                            logger.debug(f"Telegram-напоминание отправлено: {telegram_id}")
                        except Exception as e:
                            logger.error(f"Ошибка Telegram-напоминания {telegram_id}: {e}")

                    # Send via Max (закомментирован — требует юрлицо)
                    # if max_id:
                    #     try:
                    #         from max_client import send_max_message
                    #         plain_text = "⏰ Не забудьте заказать обед! 🍽\n\nПрием заказов открыт до 9:30."
                    #         await send_max_message(max_id, plain_text)
                    #         logger.debug(f"Max-напоминание отправлено: {max_id}")
                    #     except Exception as e:
                    #         logger.error(f"Ошибка Max-напоминания {max_id}: {e}")

                    # Send via VK
                    if vk_id:
                        try:
                            from vk_client import send_vk_message
                            plain_text = reminder_plain
                            await send_vk_message(vk_id, plain_text)
                            logger.debug(f"VK-напоминание отправлено: {vk_id}")
                        except Exception as e:
                            logger.error(f"Ошибка VK-напоминания {vk_id}: {e}")

                    # Send via Bitrix24 — только пользователям, у которых есть история заказов
                    if bitrix_id and self._b24_client.is_configured and has_any_order:
                        kb = [
                            [{
                                "TEXT": "🔕 Отключить напоминания",
                                "ACTION": "SEND",
                                "ACTION_VALUE": "уведомления отключить",
                                "BG_COLOR": "#555",
                                "TEXT_COLOR": "#fff",
                            }],
                            [{
                                "TEXT": "✅ Быстрый заказ",
                                "ACTION": "SEND",
                                "ACTION_VALUE": "быстрый заказ",
                                "BG_COLOR": "#2a7a2a",
                                "TEXT_COLOR": "#fff",
                            }],
                        ]
                        # Кнопка заказа инспектору — только тем, у кого есть право
                        if can_inspector:
                            kb.append([{
                                "TEXT": "🕵️ Заказать инспектору",
                                "ACTION": "SEND",
                                "ACTION_VALUE": "заказать инспектору",
                                "BG_COLOR": "#7a5c3e",
                                "TEXT_COLOR": "#fff",
                            }])
                        ok = await self._b24_client.send_message(
                            str(bitrix_id),
                            reminder_plain,
                            keyboard=kb,
                        )
                        if ok:
                            logger.debug(f"Bitrix24-напоминание отправлено: {bitrix_id}")
                        else:
                            logger.error(f"Ошибка Bitrix24-напоминания {bitrix_id}")

    async def _today_reports(self):
        """Отчёт на сегодня — день обеда, срез полный (заказ сделан накануне)."""
        from scheduled_reports import send_scheduled_reports
        if await self.is_workday(datetime.now(CONFIG.timezone)):
            await send_scheduled_reports(self.application, ['admins', 'providers'], target='today')

    async def _next_day_reports(self):
        """Отчёт на следующий рабочий день — после закрытия окна заказов в 15:00."""
        from scheduled_reports import send_scheduled_reports
        if await self.is_workday(datetime.now(CONFIG.timezone)):
            await send_scheduled_reports(self.application, ['admins', 'providers'], target='next')

    async def _accounting_report(self):
        """Бухгалтерский отчет"""
        from scheduled_reports import send_scheduled_reports
        now = datetime.now(CONFIG.timezone)
        if (now.month != (now + timedelta(days=1)).month and 
           await self.is_workday(now)):
            await send_scheduled_reports(self.application, ['accounting'])

    async def _sync_employees(self):
        """Автоматическая синхронизация сотрудников Bitrix"""
        # Инициализация синхронизатора
        async with BitrixSync() as bitrix_sync:
            await bitrix_sync.sync_employees()
        logger.info("Ежедневная синхронизация сотрудников с Bitrix выполнена")

    async def _create_backup(self):
        """Автоматическое создание резервной копии базы данных"""
        try:
            logger.info("🔄 Запуск автоматического бекапа базы данных...")
            backup_path = await backup_manager.create_backup(upload_to_cloud=True)

            if backup_path:
                logger.info(f"✅ Автоматический бекап успешно создан: {backup_path}")
            else:
                logger.error("❌ Не удалось создать автоматический бекап")

        except Exception as e:
            logger.error(f"❌ Ошибка при создании автоматического бекапа: {e}", exc_info=True)
