# -*- coding: utf-8 -*-

import asyncio
import sys
import traceback
from datetime import datetime
from pathlib import Path

from aiohttp import ClientSession, ClientTimeout, web
from aiogram import Bot, Dispatcher, F
from aiogram.filters import Command
from aiogram.fsm.storage.memory import MemoryStorage

from config import (
    LESSON_LINK,
    MAX_WORK_HOUR,
    MSK_TIMEZONE,
    PORT,
    RENDER_URL,
    SLOT_DURATION,
    TOKEN,
    TUTOR_ID,
)
from handlers_student import (
    back_to_menu_handler,
    cancel_command_handler,
    cancel_lesson_handler,
    cancel_pick_handler,
    confirm_time_handler,
    direct_reschedule_handler,
    first_lesson_class_handler,
    first_lesson_handler,
    first_lesson_name_handler,
    menu_button_handler,
    my_schedule_handler,
    my_schedule_week_handler,
    reminder_confirm_handler,
    repeat_confirm_handler,
    repeat_lesson_handler,
    repeat_time_select_handler,
    reschedule_confirm_handler,
    reschedule_day_handler,
    reschedule_lesson_handler,
    reschedule_pick_handler,
    start_handler,
    student_reschedule_agree_handler,
    student_reschedule_decline_handler,
    subject_single_handler,
    switch_week_handler,
    time_select_handler,
)
from handlers_tutor import (
    back_to_schedule_menu_handler,
    broadcast_message_handler,
    broadcast_text_handler,
    confirm_cancel_handler,
    confirm_request_handler,
    confirm_reschedule_handler,
    edit_schedule_button_handler,
    edit_schedule_week_handler,
    interactive_day_select_handler,
    interactive_save_handler,
    interactive_time_input_handler,
    reject_cancel_handler,
    reject_request_handler,
    reject_reschedule_handler,
    tutor_reschedule_confirm_handler,
    tutor_reschedule_day_handler,
    tutor_reschedule_pick_handler,
    tutor_reschedule_request_handler,
)
from storage import (
    STUDENT_CACHE,
    cleanup_stale_requests,
    close_storage,
    init_storage,
    is_postgres_active,
    load_data,
)
from tasks import (
    cleanup_task,
    delete_old_messages,
    send_daily_schedule,
    send_reminders,
    sync_storage_task,
)
from utils import (
    BroadcastMessageStates,
    CancelLessonStates,
    FirstLessonStates,
    InteractiveScheduleStates,
    RepeatLessonStates,
    RescheduleStates,
)


bot = Bot(token=TOKEN)
bot.session.timeout = 120
storage = MemoryStorage()
dp = Dispatcher(storage=storage)


# ============================================================================
# HTTP СЕРВЕР И KEEP-ALIVE
# ============================================================================

async def health_handler(request: web.Request) -> web.Response:
    return web.json_response(
        {
            "status": "ok",
            "service": "tutorbot",
            "database": "supabase" if is_postgres_active() else "local_json",
            "timestamp": datetime.now(tz=MSK_TIMEZONE).isoformat(),
        }
    )


async def root_handler(request: web.Request) -> web.Response:
    return web.Response(text="Bot is running!", status=200)


async def ping_handler(request: web.Request) -> web.Response:
    return web.Response(text="pong", status=200)


async def run_http_server() -> None:
    try:
        app = web.Application()
        app.router.add_get("/", root_handler)
        app.router.add_get("/health", health_handler)
        app.router.add_get("/health/", health_handler)
        app.router.add_get("/ping", ping_handler)
        app.router.add_get("/ping/", ping_handler)

        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, "0.0.0.0", PORT)
        await site.start()

        print(f"✅ HTTP server started on 0.0.0.0:{PORT}")
        print("=" * 70)
        print("BOT IS READY")
        print("=" * 70)
        sys.stdout.flush()

        await asyncio.Event().wait()
    except Exception as e:
        print(f"❌ ERROR: HTTP server error: {e}")
        traceback.print_exc()
        sys.exit(1)


async def keep_alive_task() -> None:
    if not RENDER_URL:
        print("ℹ️ RENDER_URL не задан, самопинг отключён")
        return
    if "api.render.com/deploy" in RENDER_URL:
        print("⚠️ RENDER_URL похож на ссылку Deploy Hook — самопинг отключён!")
        return

    await asyncio.sleep(30)
    headers = {"User-Agent": "Mozilla/5.0 (compatible; TutorBotKeepAlive/1.0)"}
    timeout = ClientTimeout(total=15)

    while True:
        try:
            await asyncio.sleep(600)
            async with ClientSession(headers=headers, timeout=timeout) as session:
                async with session.get(f"{RENDER_URL}/ping") as resp:
                    print(
                        f"🏓 Keep-alive [{resp.status}]: "
                        f"{datetime.now(tz=MSK_TIMEZONE).strftime('%H:%M:%S')}"
                    )
        except Exception as e:
            print(f"⚠️ Keep-alive error: {e}")
            await asyncio.sleep(60)


# ============================================================================
# РЕГИСТРАЦИЯ ОБРАБОТЧИКОВ И ЗАПУСК БОТА
# ============================================================================

def register_handlers() -> None:
    # Сообщения
    dp.message.register(start_handler, Command("start"))
    dp.message.register(cancel_command_handler, Command("cancel"))
    dp.message.register(menu_button_handler, F.text == "☰ Меню")
    dp.message.register(first_lesson_name_handler, FirstLessonStates.waiting_for_name)
    dp.message.register(first_lesson_class_handler, FirstLessonStates.waiting_for_class)
    dp.message.register(
        interactive_time_input_handler, InteractiveScheduleStates.waiting_for_start_time
    )
    dp.message.register(broadcast_text_handler, BroadcastMessageStates.waiting_for_message)

    # Общие и ученические callback-кнопки
    dp.callback_query.register(first_lesson_handler, F.data == "first_lesson")
    dp.callback_query.register(repeat_lesson_handler, F.data == "repeat_lesson")
    dp.callback_query.register(reschedule_lesson_handler, F.data == "reschedule_lesson")
    dp.callback_query.register(cancel_lesson_handler, F.data == "cancel_lesson")
    dp.callback_query.register(my_schedule_handler, F.data == "my_schedule")
    dp.callback_query.register(
        my_schedule_week_handler, F.data.startswith("my_schedule_week_")
    )
    dp.callback_query.register(back_to_menu_handler, F.data == "back_to_menu")
    dp.callback_query.register(
        subject_single_handler, F.data.startswith("subject_single_")
    )
    dp.callback_query.register(switch_week_handler, F.data.startswith("switch_week_"))

    dp.callback_query.register(
        time_select_handler,
        F.data.startswith("time_"),
        FirstLessonStates.waiting_for_time,
    )
    dp.callback_query.register(confirm_time_handler, F.data.startswith("confirm_time_"))

    dp.callback_query.register(
        repeat_time_select_handler,
        F.data.startswith("repeat_time_"),
        RepeatLessonStates.waiting_for_time,
    )
    dp.callback_query.register(
        repeat_confirm_handler, F.data.startswith("repeat_confirm_")
    )

    dp.callback_query.register(
        reschedule_pick_handler,
        F.data.startswith("reschedule_pick_"),
        RescheduleStates.choosing_lesson,
    )
    dp.callback_query.register(
        direct_reschedule_handler, F.data.startswith("direct_reschedule_")
    )
    dp.callback_query.register(
        reschedule_day_handler, F.data.startswith("reschedule_day_")
    )
    dp.callback_query.register(
        reschedule_confirm_handler, F.data.startswith("reschedule_confirm_")
    )

    dp.callback_query.register(
        reminder_confirm_handler, F.data.startswith("reminder_confirm_")
    )

    dp.callback_query.register(
        cancel_pick_handler,
        F.data.startswith("cancel_pick_"),
        CancelLessonStates.choosing_lesson,
    )
    dp.callback_query.register(
        student_reschedule_agree_handler,
        F.data.startswith("student_reschedule_agree_"),
    )
    dp.callback_query.register(
        student_reschedule_decline_handler,
        F.data.startswith("student_reschedule_decline_"),
    )

    # Кнопки репетитора
    dp.callback_query.register(
        edit_schedule_button_handler, F.data == "edit_schedule"
    )
    dp.callback_query.register(
        edit_schedule_week_handler, F.data.startswith("edit_week_")
    )
    dp.callback_query.register(
        interactive_day_select_handler, F.data.startswith("iday_")
    )
    dp.callback_query.register(interactive_save_handler, F.data == "save_schedule")
    dp.callback_query.register(
        back_to_schedule_menu_handler, F.data == "back_to_schedule_menu"
    )

    dp.callback_query.register(
        confirm_reschedule_handler, F.data.startswith("confirm_reschedule_")
    )
    dp.callback_query.register(
        reject_reschedule_handler, F.data.startswith("reject_reschedule_")
    )
    dp.callback_query.register(
        confirm_cancel_handler, F.data.startswith("confirm_cancel_")
    )
    dp.callback_query.register(
        reject_cancel_handler, F.data.startswith("reject_cancel_")
    )
    dp.callback_query.register(
        confirm_request_handler,
        F.data.startswith("confirm_")
        & ~F.data.startswith("confirm_reschedule_")
        & ~F.data.startswith("confirm_cancel_")
        & ~F.data.startswith("confirm_time_"),
    )
    dp.callback_query.register(
        reject_request_handler,
        F.data.startswith("reject_")
        & ~F.data.startswith("reject_reschedule_")
        & ~F.data.startswith("reject_cancel_"),
    )

    dp.callback_query.register(
        tutor_reschedule_request_handler, F.data == "tutor_reschedule_request"
    )
    dp.callback_query.register(
        tutor_reschedule_pick_handler, F.data.startswith("tutor_reschedule_pick_")
    )
    dp.callback_query.register(
        tutor_reschedule_day_handler, F.data.startswith("tutor_reschedule_day_")
    )
    dp.callback_query.register(
        tutor_reschedule_confirm_handler, F.data.startswith("tutor_reschedule_confirm_")
    )

    dp.callback_query.register(
        broadcast_message_handler, F.data == "broadcast_message"
    )

    print(f"✅ Зарегистрировано {len(dp.message.handlers)} message handlers")
    print(f"✅ Зарегистрировано {len(dp.callback_query.handlers)} callback handlers")


async def start_bot() -> None:
    register_handlers()

    # Фоновые задачи запускаются ровно один раз
    bg_tasks = [
        asyncio.create_task(send_reminders(bot)),
        asyncio.create_task(send_daily_schedule(bot)),
        asyncio.create_task(cleanup_task(bot)),
        asyncio.create_task(keep_alive_task()),
        asyncio.create_task(delete_old_messages(bot)),
        asyncio.create_task(sync_storage_task()),
    ]

    retry_count = 0
    max_retries = 10

    try:
        while retry_count < max_retries:
            try:
                print("📡 Удаляем вебхук...")
                await bot.delete_webhook(drop_pending_updates=True)
                print("✅ Вебхук удалён. Запускаю polling...")
                sys.stdout.flush()

                retry_count = 0
                await dp.start_polling(bot, skip_updates=True, handle_signals=False)
                break
            except Exception as e:
                error_msg = str(e).lower()
                if "conflict" in error_msg or "getupdates" in error_msg:
                    retry_count += 1
                    wait_time = min(10 * (2 ** retry_count), 600)
                    print(
                        f"⚠️ Telegram Conflict! Повтор {retry_count}/{max_retries} "
                        f"через {wait_time} сек..."
                    )
                    sys.stdout.flush()
                    await asyncio.sleep(wait_time)
                    continue

                print(f"❌ ERROR: Bot error: {e}")
                traceback.print_exc()
                await asyncio.sleep(5)

        if retry_count >= max_retries:
            print(f"❌ КРИТИЧЕСКАЯ ОШИБКА: {max_retries} попыток не удалось подключиться")
            sys.exit(1)
    finally:
        for t in bg_tasks:
            t.cancel()


async def main() -> None:
    print("=" * 70)
    print("INITIALIZING TUTOR BOT (SUPABASE + MULTI-WEEK)")
    print("=" * 70)
    print(f"🔌 Port: {PORT}")
    print(f"🔐 Token: {'✅ OK' if TOKEN else '❌ NOT SET'}")
    print(f"👨‍🏫 Tutor ID: {TUTOR_ID}")
    print(f"🔗 Lesson link: {'✅ OK' if LESSON_LINK else '❌ NOT SET'}")
    print(f"🌐 Render URL: {RENDER_URL if RENDER_URL else '❌ NOT SET'}")
    print(f"⏰ Max work hour: {MAX_WORK_HOUR}:00 | Slot: {SLOT_DURATION} min | MSK (UTC+3)")
    print("=" * 70)
    sys.stdout.flush()

    lockfile = Path("./.botrunning.lock")
    try:
        if lockfile.exists():
            lockfile.unlink()
        lockfile.write_text("active", encoding="utf-8")
    except Exception:
        pass

    await init_storage()
    await cleanup_stale_requests()

    print(f"📊 База данных: {'Supabase PostgreSQL' if is_postgres_active() else 'Local JSON'}")
    print(f"📊 STUDENT_CACHE: {len(STUDENT_CACHE)} записей")
    print(f"📊 Расписание (недель): {len(load_data('schedule'))}")
    print(f"📊 Подтверждённые занятия: {len(load_data('confirmed_lessons'))}")
    print(f"📊 Ученики: {len(load_data('students'))}")
    print(f"📊 Лог сообщений: {len(load_data('message_log'))}")
    sys.stdout.flush()

    http_task = asyncio.create_task(run_http_server())
    try:
        await start_bot()
    except KeyboardInterrupt:
        print("🛑 Bot stopped by user")
    except Exception as e:
        print(f"❌ ERROR: Main thread error: {e}")
        traceback.print_exc()
    finally:
        http_task.cancel()
        await bot.session.close()
        await close_storage()
        try:
            if lockfile.exists():
                lockfile.unlink()
        except Exception:
            pass
        print("✅ Bot stopped correctly")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("🛑 Bot stopped")
    except Exception as e:
        print(f"❌ ERROR: {e}")
        traceback.print_exc()
