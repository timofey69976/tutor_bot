# -*- coding: utf-8 -*-

import asyncio
from datetime import datetime

from aiogram import Bot

from config import DAYS_ORDER, DAYS_RU, LESSON_LINK, MSK_TIMEZONE, TUTOR_ID
from keyboards import persistent_menu_keyboard, reminder_student_keyboard
from storage import (
    cleanup_stale_requests,
    load_data,
    save_data,
    sync_dirty_keys,
    touch_db,
)
from utils import esc, parse_lesson_datetime


async def log_message(chat_id: int, message_id: int, message_type: str = "bot") -> None:
    message_log = load_data("message_log")
    message_key = f"{chat_id}_{message_id}"
    message_log[message_key] = {
        "chat_id": chat_id,
        "message_id": message_id,
        "type": message_type,
        "timestamp": datetime.now(tz=MSK_TIMEZONE).isoformat(),
    }
    await save_data("message_log", message_log)


async def send_reminders(bot: Bot) -> None:
    await asyncio.sleep(15)
    last_db_touch = datetime.now(tz=MSK_TIMEZONE)

    while True:
        try:
            now = datetime.now(tz=MSK_TIMEZONE)

            # Раз в час делаем лёгкий запрос к таблице bot_storage в Supabase
            if (now - last_db_touch).total_seconds() >= 3600:
                await touch_db()
                last_db_touch = now

            confirmed = load_data("confirmed_lessons")
            changed = False

            for lesson_id, lesson in list(confirmed.items()):
                try:
                    if lesson.get("reminder_sent"):
                        continue

                    lesson_dt = parse_lesson_datetime(lesson.get("lesson_datetime", ""))
                    if not lesson_dt:
                        continue

                    time_diff = (lesson_dt - now).total_seconds()
                    if 3000 <= time_diff <= 3720:
                        student_id = lesson.get("student_id")
                        student_name = esc(lesson.get("student_name", "Ученик"))
                        subject = esc(lesson.get("subject", "Занятие"))
                        date_str = lesson_dt.strftime("%d.%m.%Y")
                        time_str = lesson_dt.strftime("%H:%M")

                        link_block = (
                            f"\n🔗 Ссылка для подключения:\n{LESSON_LINK}"
                            if LESSON_LINK
                            else ""
                        )

                        try:
                            msg_student = await bot.send_message(
                                student_id,
                                f"⏰ <b>Напоминание о занятии!</b>\n\n"
                                f"Предмет: {subject}\n"
                                f"Дата: {date_str}\n"
                                f"Время: {time_str}\n\n"
                                f"Занятие начинается через 1 час! 📚"
                                f"{link_block}",
                                parse_mode="HTML",
                                reply_markup=reminder_student_keyboard(lesson_id),
                                disable_web_page_preview=True,
                            )
                            await log_message(student_id, msg_student.message_id)
                        except Exception as e:
                            print(f"⚠️ Ошибка отправки напоминания ученику {student_id}: {e}")

                        try:
                            msg_tutor = await bot.send_message(
                                TUTOR_ID,
                                f"⏰ <b>Напоминание о занятии!</b>\n\n"
                                f"Ученик: {student_name}\n"
                                f"Предмет: {subject}\n"
                                f"Дата: {date_str}\n"
                                f"Время: {time_str}\n\n"
                                f"Занятие начинается через 1 час! 📚"
                                f"{link_block}",
                                parse_mode="HTML",
                                reply_markup=persistent_menu_keyboard(),
                                disable_web_page_preview=True,
                            )
                            await log_message(TUTOR_ID, msg_tutor.message_id)
                        except Exception as e:
                            print(f"⚠️ Ошибка отправки напоминания репетитору: {e}")

                        confirmed[lesson_id]["reminder_sent"] = True
                        changed = True
                        print(f"✅ Напоминание обработано для занятия {lesson_id}")
                except Exception as e:
                    print(f"⚠️ Ошибка обработки напоминания {lesson_id}: {e}")

            if changed:
                await save_data("confirmed_lessons", confirmed)

            await asyncio.sleep(60)
        except Exception as e:
            print(f"⚠️ Ошибка в send_reminders: {e}")
            await asyncio.sleep(60)


async def send_daily_schedule(bot: Bot) -> None:
    await asyncio.sleep(45)

    while True:
        try:
            now = datetime.now(tz=MSK_TIMEZONE)
            today_iso = now.date().isoformat()

            if now.hour == 8 and 0 <= now.minute < 15:
                meta = load_data("meta")
                if meta.get("last_daily_schedule_date") != today_iso:
                    all_lessons = load_data("confirmed_lessons")
                    today_date = now.date()
                    today_lessons = []

                    for lesson_id, lesson in all_lessons.items():
                        dt = parse_lesson_datetime(lesson.get("lesson_datetime", ""))
                        if dt and dt.date() == today_date:
                            today_lessons.append((dt, lesson))

                    today_lessons.sort(key=lambda pair: pair[0])
                    day_name = DAYS_RU.get(DAYS_ORDER[now.weekday()], "")

                    if today_lessons:
                        message = (
                            f"📚 <b>Расписание на сегодня</b>\n\n"
                            f"{day_name}, {now.strftime('%d.%m.%Y')}\n\n"
                        )
                        for dt, lesson in today_lessons:
                            mark = " 👍" if lesson.get("student_confirmed") else ""
                            message += (
                                f"🕐 {dt.strftime('%H:%M')} - "
                                f"{esc(lesson.get('student_name', 'Неизвестный'))}, "
                                f"{esc(lesson.get('student_class', ''))}, "
                                f"{esc(lesson.get('subject', 'Занятие'))}{mark}\n"
                            )
                    else:
                        message = f"📭 На сегодня ({day_name}) нет занятий"

                    msg = await bot.send_message(
                        TUTOR_ID,
                        message,
                        parse_mode="HTML",
                        reply_markup=persistent_menu_keyboard(),
                    )
                    await log_message(TUTOR_ID, msg.message_id)

                    meta["last_daily_schedule_date"] = today_iso
                    await save_data("meta", meta)
                    print(f"✅ Утреннее расписание отправлено за {today_iso}")

            await asyncio.sleep(60)
        except Exception as e:
            print(f"⚠️ Ошибка в send_daily_schedule: {e}")
            await asyncio.sleep(60)


async def cleanup_task(bot: Bot) -> None:
    await asyncio.sleep(300)
    while True:
        try:
            await cleanup_stale_requests()
            await asyncio.sleep(3600)
        except Exception as e:
            print(f"⚠️ Ошибка в cleanup_task: {e}")
            await asyncio.sleep(60)


async def delete_old_messages(bot: Bot) -> None:
    await asyncio.sleep(600)
    while True:
        try:
            now = datetime.now(tz=MSK_TIMEZONE)
            message_log = load_data("message_log")

            if not message_log:
                await asyncio.sleep(3600)
                continue

            deleted_count = 0
            keys_to_delete = []

            for message_key, info in message_log.items():
                try:
                    msg_time = datetime.fromisoformat(info.get("timestamp", ""))
                    if msg_time.tzinfo is None:
                        msg_time = msg_time.replace(tzinfo=MSK_TIMEZONE)
                    if (now - msg_time).total_seconds() > 86400:
                        keys_to_delete.append((message_key, info))
                except Exception:
                    keys_to_delete.append((message_key, info))

            for message_key, info in keys_to_delete:
                try:
                    chat_id = info.get("chat_id")
                    message_id = info.get("message_id")
                    if chat_id and message_id:
                        await bot.delete_message(chat_id=chat_id, message_id=message_id)
                        deleted_count += 1
                except Exception:
                    pass
                message_log.pop(message_key, None)

            if keys_to_delete:
                await save_data("message_log", message_log)
                print(f"✅ Удалено старых сообщений: {deleted_count}")

            await asyncio.sleep(3600)
        except Exception as e:
            print(f"⚠️ Ошибка в delete_old_messages: {e}")
            await asyncio.sleep(3600)


async def sync_storage_task() -> None:
    await asyncio.sleep(60)
    while True:
        try:
            await sync_dirty_keys()
        except Exception as e:
            print(f"⚠️ Ошибка фоновой синхронизации: {e}")
        await asyncio.sleep(120)
