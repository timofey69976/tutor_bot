# -*- coding: utf-8 -*-

from datetime import datetime

from aiogram import Bot, types
from aiogram.fsm.context import FSMContext
from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup

from config import LESSON_LINK, MSK_TIMEZONE, TUTOR_ID
from keyboards import (
    build_days_view,
    create_time_keyboard,
    lessons_list_keyboard,
    main_menu_keyboard,
    persistent_menu_keyboard,
    subjects_keyboard_single,
    tutor_cancel_confirm_keyboard,
    tutor_confirm_keyboard,
    tutor_reschedule_confirm_keyboard,
    week_switch_button,
)
from storage import load_data, save_data
from tasks import log_message
from utils import (
    FirstLessonStates,
    MyScheduleStates,
    RepeatLessonStates,
    RescheduleStates,
    CancelLessonStates,
    cache_student_info,
    create_request_id,
    esc,
    format_student_schedule_message,
    format_tutor_schedule_message,
    get_available_times,
    get_lesson_datetime,
    get_lesson_week_offset,
    get_student_info,
    get_student_lessons,
    get_tutor_lessons,
    get_week_schedule,
    is_datetime_booked,
    is_slot_in_past,
    parse_lesson_datetime,
    safe_handler,
)


async def start_handler(message: types.Message, state: FSMContext) -> None:
    await state.clear()
    user_id = message.from_user.id
    name = message.from_user.first_name or "Гость"

    if user_id == TUTOR_ID:
        welcome_text = f"🎓 Добро пожаловать, {name}!\n\nВы авторизованы как репетитор."
    else:
        welcome_text = f"👋 Добро пожаловать, {name}!\n\nВыберите действие:"

    msg1 = await message.answer(welcome_text, reply_markup=persistent_menu_keyboard())
    await log_message(user_id, msg1.message_id)

    msg2 = await message.answer("Выберите действие:", reply_markup=main_menu_keyboard(user_id))
    await log_message(user_id, msg2.message_id)


async def menu_button_handler(message: types.Message, state: FSMContext) -> None:
    await state.clear()
    user_id = message.from_user.id
    msg = await message.answer("📌 Главное меню", reply_markup=main_menu_keyboard(user_id))
    await log_message(user_id, msg.message_id)


async def cancel_command_handler(message: types.Message, state: FSMContext) -> None:
    await state.clear()
    user_id = message.from_user.id
    msg = await message.answer(
        "❌ Действие отменено.\n📌 Главное меню",
        reply_markup=main_menu_keyboard(user_id),
    )
    await log_message(user_id, msg.message_id)


@safe_handler
async def back_to_menu_handler(callback: types.CallbackQuery, state: FSMContext) -> None:
    await state.clear()
    user_id = callback.from_user.id
    try:
        await callback.message.edit_text(
            "📌 Главное меню", reply_markup=main_menu_keyboard(user_id)
        )
    except Exception as e:
        if "message is not modified" not in str(e).lower():
            raise
    await callback.answer()


# ============================================================================
# МОЁ РАСПИСАНИЕ (С ПЕРЕКЛЮЧЕНИЕМ НЕДЕЛЬ)
# ============================================================================

async def _render_my_schedule(
    callback: types.CallbackQuery, week_offset: int
) -> None:
    user_id = callback.from_user.id
    if user_id == TUTOR_ID:
        lessons = get_tutor_lessons(week_offset=week_offset)
        message_text = format_tutor_schedule_message(lessons, week_offset=week_offset)
    else:
        lessons = get_student_lessons(user_id, week_offset=week_offset)
        message_text = format_student_schedule_message(lessons, week_offset=week_offset)

    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [week_switch_button("my_schedule_week_", week_offset)],
            [InlineKeyboardButton(text="⬅️ Вернуться в меню", callback_data="back_to_menu")],
        ]
    )
    try:
        await callback.message.edit_text(message_text, reply_markup=kb, parse_mode="HTML")
    except Exception as e:
        if "message is not modified" not in str(e).lower():
            raise
    await callback.answer()


@safe_handler
async def my_schedule_handler(callback: types.CallbackQuery, state: FSMContext) -> None:
    await state.set_state(MyScheduleStates.viewing_schedule)
    await _render_my_schedule(callback, week_offset=0)


@safe_handler
async def my_schedule_week_handler(callback: types.CallbackQuery, state: FSMContext) -> None:
    week_offset = int(callback.data.replace("my_schedule_week_", "", 1))
    await state.set_state(MyScheduleStates.viewing_schedule)
    await _render_my_schedule(callback, week_offset=week_offset)


# ============================================================================
# ПЕРВОЕ И ПОВТОРНОЕ ЗАНЯТИЕ
# ============================================================================

@safe_handler
async def first_lesson_handler(callback: types.CallbackQuery, state: FSMContext) -> None:
    await state.clear()
    await callback.message.edit_text(
        "👤 Как вас зовут?",
        reply_markup=InlineKeyboardMarkup(
            inline_keyboard=[
                [InlineKeyboardButton(text="❌ Отменить", callback_data="back_to_menu")]
            ]
        ),
    )
    await state.set_state(FirstLessonStates.waiting_for_name)
    await callback.answer()


async def first_lesson_name_handler(message: types.Message, state: FSMContext) -> None:
    if not message.text:
        await message.answer("❌ Пожалуйста, введите имя текстом.")
        return
    name = message.text.strip()
    if len(name) < 2:
        await message.answer("❌ Пожалуйста, введите корректное имя (минимум 2 буквы).")
        return

    await state.update_data(student_name=name)
    await state.set_state(FirstLessonStates.waiting_for_class)

    msg = await message.answer(
        f"📚 Спасибо, {name}! В каком классе вы учитесь?",
        reply_markup=InlineKeyboardMarkup(
            inline_keyboard=[
                [InlineKeyboardButton(text="❌ Отменить", callback_data="back_to_menu")]
            ]
        ),
    )
    await log_message(message.from_user.id, msg.message_id)


async def first_lesson_class_handler(message: types.Message, state: FSMContext) -> None:
    if not message.text:
        await message.answer("❌ Пожалуйста, введите класс текстом.")
        return
    class_str = message.text.strip()
    if not class_str:
        await message.answer("❌ Пожалуйста, введите класс.")
        return

    await state.update_data(class_grade=class_str)
    await state.set_state(FirstLessonStates.waiting_for_subject)

    msg = await message.answer(
        "📖 Выберите предмет:", reply_markup=subjects_keyboard_single()
    )
    await log_message(message.from_user.id, msg.message_id)


@safe_handler
async def repeat_lesson_handler(callback: types.CallbackQuery, state: FSMContext) -> None:
    student_id = callback.from_user.id
    student_info = get_student_info(student_id)

    if not student_info:
        await callback.message.edit_text(
            "❌ Ваши данные пока не найдены.\n\n"
            'Пожалуйста, сначала запишитесь через кнопку "🎓 Первое занятие".',
            reply_markup=InlineKeyboardMarkup(
                inline_keyboard=[
                    [InlineKeyboardButton(text="🎓 Первое занятие", callback_data="first_lesson")],
                    [InlineKeyboardButton(text="⬅️ Вернуться в меню", callback_data="back_to_menu")],
                ]
            ),
        )
        await callback.answer()
        return

    await state.update_data(
        student_name=student_info["name"],
        class_grade=student_info["grade"],
    )
    await state.set_state(RepeatLessonStates.waiting_for_subject)
    await callback.message.edit_text(
        "📖 Выберите предмет:", reply_markup=subjects_keyboard_single()
    )
    await callback.answer()


@safe_handler
async def subject_single_handler(callback: types.CallbackQuery, state: FSMContext) -> None:
    subject = callback.data.replace("subject_single_", "", 1)
    current_state = await state.get_state()

    if current_state == FirstLessonStates.waiting_for_subject.state:
        day_prefix = "time_"
        await state.set_state(FirstLessonStates.waiting_for_time)
    elif current_state == RepeatLessonStates.waiting_for_subject.state:
        day_prefix = "repeat_time_"
        await state.set_state(RepeatLessonStates.waiting_for_time)
    else:
        await callback.answer(
            "⚠️ Сессия устарела. Начните запись из главного меню.", show_alert=True
        )
        return

    await state.update_data(subject=subject, day_prefix=day_prefix, week_offset=0)
    schedule = get_week_schedule(0)
    text, kb = build_days_view(day_prefix, 0, schedule)
    await callback.message.edit_text(text, reply_markup=kb, parse_mode="HTML")
    await callback.answer()


@safe_handler
async def switch_week_handler(callback: types.CallbackQuery, state: FSMContext) -> None:
    week_offset = int(callback.data.replace("switch_week_", "", 1))
    data = await state.get_data()
    day_prefix = data.get("day_prefix")

    if not day_prefix:
        await callback.answer(
            "⚠️ Сессия устарела. Начните выбор заново из меню.", show_alert=True
        )
        return

    await state.update_data(week_offset=week_offset)
    schedule = get_week_schedule(week_offset)
    text, kb = build_days_view(day_prefix, week_offset, schedule)

    try:
        await callback.message.edit_text(text, reply_markup=kb, parse_mode="HTML")
    except Exception as e:
        if "message is not modified" not in str(e).lower():
            raise
    await callback.answer()


@safe_handler
async def time_select_handler(callback: types.CallbackQuery, state: FSMContext) -> None:
    day_name = callback.data.replace("time_", "", 1)
    week_offset = (await state.get_data()).get("week_offset", 0)
    schedule = get_week_schedule(week_offset)
    times = get_available_times(day_name, schedule, week_offset)

    if not times:
        await callback.answer(
            "❌ На этот день нет доступных свободных слотов", show_alert=True
        )
        return

    kb = create_time_keyboard(times, day_name, "confirm_time")
    kb.inline_keyboard.append(
        [InlineKeyboardButton(text="⬅️ Назад к дням", callback_data=f"switch_week_{week_offset}")]
    )
    await callback.message.edit_text("⏰ Выберите время:", reply_markup=kb)
    await callback.answer()


@safe_handler
async def confirm_time_handler(
    callback: types.CallbackQuery, state: FSMContext, bot: Bot
) -> None:
    parts = callback.data.split("_")
    day_name = parts[2]
    time_str = "_".join(parts[3:])

    data = await state.get_data()
    week_offset = data.get("week_offset", 0)
    student_name = data.get("student_name")
    student_class = data.get("class_grade", "")
    subject = data.get("subject", "")
    student_id = callback.from_user.id

    if not student_name or not subject:
        await callback.answer(
            "⚠️ Сессия устарела. Начните запись заново из меню.", show_alert=True
        )
        return

    lesson_dt = get_lesson_datetime(day_name, time_str, week_offset)
    if not lesson_dt:
        await callback.answer("❌ Не удалось определить время занятия.", show_alert=True)
        return
    if is_slot_in_past(lesson_dt):
        await callback.answer(
            "❌ Это время уже прошло. Выберите другое.", show_alert=True
        )
        return
    if is_datetime_booked(lesson_dt):
        await callback.answer(
            "❌ Это время уже занято. Пожалуйста, выберите другое.", show_alert=True
        )
        return

    await cache_student_info(student_id, student_name, student_class)

    request_id = create_request_id()
    pending = load_data("pending_requests")
    pending[request_id] = {
        "student_id": student_id,
        "student_name": student_name,
        "student_class": student_class,
        "subject": subject,
        "lesson_datetime": lesson_dt.isoformat(),
        "timestamp": datetime.now(tz=MSK_TIMEZONE).isoformat(),
        "status": "pending",
    }
    await save_data("pending_requests", pending)

    date_str = lesson_dt.strftime("%d.%m.%Y")
    time_fmt = lesson_dt.strftime("%H:%M")

    msg_tutor = await bot.send_message(
        TUTOR_ID,
        f"📋 <b>Новый запрос на занятие!</b>\n\n"
        f"👤 Ученик: {esc(student_name)}\n"
        f"📚 Класс: {esc(student_class)}\n"
        f"📖 Предмет: {esc(subject)}\n"
        f"📅 Дата: {date_str}\n"
        f"⏰ Время: {time_fmt}",
        reply_markup=tutor_confirm_keyboard(request_id),
        parse_mode="HTML",
    )
    await log_message(TUTOR_ID, msg_tutor.message_id)

    await callback.message.edit_text(
        f"✅ Запрос отправлен!\n\n"
        f"Репетитор рассмотрит ваш запрос.\n"
        f"Время занятия: {date_str} {time_fmt}\n\n"
        f"Предмет: {esc(subject)}",
        reply_markup=InlineKeyboardMarkup(
            inline_keyboard=[
                [InlineKeyboardButton(text="📌 В главное меню", callback_data="back_to_menu")]
            ]
        ),
        parse_mode="HTML",
    )
    await state.clear()
    await callback.answer()


@safe_handler
async def repeat_time_select_handler(
    callback: types.CallbackQuery, state: FSMContext
) -> None:
    day_name = callback.data.replace("repeat_time_", "", 1)
    week_offset = (await state.get_data()).get("week_offset", 0)
    schedule = get_week_schedule(week_offset)
    times = get_available_times(day_name, schedule, week_offset)

    if not times:
        await callback.answer(
            "❌ На этот день нет доступных свободных слотов", show_alert=True
        )
        return

    kb = create_time_keyboard(times, day_name, "repeat_confirm")
    kb.inline_keyboard.append(
        [InlineKeyboardButton(text="⬅️ Назад к дням", callback_data=f"switch_week_{week_offset}")]
    )
    await callback.message.edit_text("⏰ Выберите время:", reply_markup=kb)
    await callback.answer()


@safe_handler
async def repeat_confirm_handler(
    callback: types.CallbackQuery, state: FSMContext, bot: Bot
) -> None:
    parts = callback.data.split("_")
    day_name = parts[2]
    time_str = "_".join(parts[3:])

    data = await state.get_data()
    week_offset = data.get("week_offset", 0)
    subject = data.get("subject", "")
    student_id = callback.from_user.id

    if not subject:
        await callback.answer(
            "⚠️ Сессия устарела. Начните запись заново из меню.", show_alert=True
        )
        return

    student_info = get_student_info(student_id)
    if not student_info:
        await callback.answer(
            "❌ Данные ученика не найдены. Сначала запишитесь на первое занятие!",
            show_alert=True,
        )
        return

    lesson_dt = get_lesson_datetime(day_name, time_str, week_offset)
    if not lesson_dt:
        await callback.answer("❌ Не удалось определить время занятия.", show_alert=True)
        return
    if is_slot_in_past(lesson_dt):
        await callback.answer(
            "❌ Это время уже прошло. Выберите другое.", show_alert=True
        )
        return
    if is_datetime_booked(lesson_dt):
        await callback.answer(
            "❌ Это время уже занято. Пожалуйста, выберите другое.", show_alert=True
        )
        return

    student_name = student_info["name"]
    student_class = student_info["grade"]

    request_id = create_request_id()
    pending = load_data("pending_requests")
    pending[request_id] = {
        "student_id": student_id,
        "student_name": student_name,
        "student_class": student_class,
        "subject": subject,
        "lesson_datetime": lesson_dt.isoformat(),
        "timestamp": datetime.now(tz=MSK_TIMEZONE).isoformat(),
        "status": "pending",
        "type": "repeat",
    }
    await save_data("pending_requests", pending)

    date_str = lesson_dt.strftime("%d.%m.%Y")
    time_fmt = lesson_dt.strftime("%H:%M")

    msg_tutor = await bot.send_message(
        TUTOR_ID,
        f"📋 <b>Новый запрос на повторное занятие!</b>\n\n"
        f"👤 Ученик: {esc(student_name)}\n"
        f"📚 Класс: {esc(student_class)}\n"
        f"📖 Предмет: {esc(subject)}\n"
        f"📅 Дата: {date_str}\n"
        f"⏰ Время: {time_fmt}",
        reply_markup=tutor_confirm_keyboard(request_id),
        parse_mode="HTML",
    )
    await log_message(TUTOR_ID, msg_tutor.message_id)

    await callback.message.edit_text(
        f"✅ Запрос отправлен!\n\n"
        f"Репетитор рассмотрит ваш запрос.\n"
        f"Время занятия: {date_str} {time_fmt}\n\n"
        f"Предмет: {esc(subject)}",
        reply_markup=InlineKeyboardMarkup(
            inline_keyboard=[
                [InlineKeyboardButton(text="📌 В главное меню", callback_data="back_to_menu")]
            ]
        ),
        parse_mode="HTML",
    )
    await state.clear()
    await callback.answer()


# ============================================================================
# ПЕРЕНОС ЗАНЯТИЯ (ИЗ МЕНЮ, НАПОМИНАНИЯ ИЛИ УВЕДОМЛЕНИЯ О КОНФЛИКТЕ)
# ============================================================================

async def _open_reschedule_days(
    callback: types.CallbackQuery, state: FSMContext, lesson_id: str
) -> None:
    confirmed = load_data("confirmed_lessons")
    if lesson_id not in confirmed:
        await callback.answer("❌ Занятие не найдено или уже отменено.", show_alert=True)
        return

    lesson = confirmed[lesson_id]
    if lesson.get("student_id") != callback.from_user.id:
        await callback.answer("⛔ Это не ваше занятие.", show_alert=True)
        return

    lesson_dt = parse_lesson_datetime(lesson.get("lesson_datetime", ""))
    week_offset = get_lesson_week_offset(lesson_dt) if lesson_dt else 0

    await state.update_data(
        reschedule_lesson_id=lesson_id,
        reschedule_subject=lesson.get("subject", "Занятие"),
        day_prefix="reschedule_day_",
        week_offset=week_offset,
    )
    await state.set_state(RescheduleStates.waiting_for_new_time)

    schedule = get_week_schedule(week_offset)
    text, kb = build_days_view("reschedule_day_", week_offset, schedule)
    await callback.message.edit_text(text, reply_markup=kb, parse_mode="HTML")
    await callback.answer()


@safe_handler
async def reschedule_lesson_handler(
    callback: types.CallbackQuery, state: FSMContext
) -> None:
    lessons = get_student_lessons(callback.from_user.id, only_upcoming=True)
    if not lessons:
        await callback.message.edit_text(
            "❌ У вас пока нет предстоящих занятий для переноса.",
            reply_markup=InlineKeyboardMarkup(
                inline_keyboard=[
                    [InlineKeyboardButton(text="⬅️ Вернуться в меню", callback_data="back_to_menu")]
                ]
            ),
        )
        await callback.answer()
        return

    await state.set_state(RescheduleStates.choosing_lesson)
    await callback.message.edit_text(
        "📅 Выберите занятие для переноса:",
        reply_markup=lessons_list_keyboard(lessons, "reschedule_pick", for_tutor=False),
    )
    await callback.answer()


@safe_handler
async def reschedule_pick_handler(
    callback: types.CallbackQuery, state: FSMContext
) -> None:
    lesson_id = callback.data.replace("reschedule_pick_", "", 1)
    await _open_reschedule_days(callback, state, lesson_id)


@safe_handler
async def direct_reschedule_handler(
    callback: types.CallbackQuery, state: FSMContext
) -> None:
    lesson_id = callback.data.replace("direct_reschedule_", "", 1)
    await _open_reschedule_days(callback, state, lesson_id)


@safe_handler
async def reschedule_day_handler(
    callback: types.CallbackQuery, state: FSMContext
) -> None:
    day_name = callback.data.replace("reschedule_day_", "", 1)
    week_offset = (await state.get_data()).get("week_offset", 0)
    schedule = get_week_schedule(week_offset)
    times = get_available_times(day_name, schedule, week_offset)

    if not times:
        await callback.answer(
            "❌ На этот день нет доступных свободных слотов", show_alert=True
        )
        return

    kb = create_time_keyboard(times, day_name, "reschedule_confirm")
    kb.inline_keyboard.append(
        [InlineKeyboardButton(text="⬅️ Назад к дням", callback_data=f"switch_week_{week_offset}")]
    )
    await callback.message.edit_text("⏰ Выберите новое время:", reply_markup=kb)
    await callback.answer()


@safe_handler
async def reschedule_confirm_handler(
    callback: types.CallbackQuery, state: FSMContext, bot: Bot
) -> None:
    parts = callback.data.split("_")
    day_name = parts[2]
    time_str = "_".join(parts[3:])

    data = await state.get_data()
    week_offset = data.get("week_offset", 0)
    lesson_id = data.get("reschedule_lesson_id")
    subject = data.get("reschedule_subject", "Занятие")
    student_id = callback.from_user.id

    if not lesson_id:
        await callback.answer(
            "⚠️ Сессия устарела. Начните перенос заново из меню.", show_alert=True
        )
        return

    confirmed = load_data("confirmed_lessons")
    if lesson_id not in confirmed or confirmed[lesson_id].get("student_id") != student_id:
        await callback.answer("❌ Занятие не найдено.", show_alert=True)
        return

    new_dt = get_lesson_datetime(day_name, time_str, week_offset)
    if not new_dt:
        await callback.answer("❌ Не удалось определить время занятия.", show_alert=True)
        return
    if is_slot_in_past(new_dt):
        await callback.answer(
            "❌ Это время уже прошло. Выберите другое.", show_alert=True
        )
        return
    if is_datetime_booked(new_dt, exclude_lesson_id=lesson_id):
        await callback.answer(
            "❌ Это время уже занято. Пожалуйста, выберите другое.", show_alert=True
        )
        return

    student_info = get_student_info(student_id)
    if not student_info:
        lesson = confirmed[lesson_id]
        student_name = lesson.get("student_name", "Ученик")
        student_class = lesson.get("student_class", "")
        await cache_student_info(student_id, student_name, student_class)
    else:
        student_name = student_info["name"]
        student_class = student_info["grade"]

    reschedule_id = create_request_id()
    pending_reschedules = load_data("pending_reschedules")
    pending_reschedules[reschedule_id] = {
        "lesson_id": lesson_id,
        "student_id": student_id,
        "student_name": student_name,
        "student_class": student_class,
        "subject": subject,
        "new_lesson_datetime": new_dt.isoformat(),
        "timestamp": datetime.now(tz=MSK_TIMEZONE).isoformat(),
        "status": "pending",
    }
    await save_data("pending_reschedules", pending_reschedules)

    date_str = new_dt.strftime("%d.%m.%Y")
    time_fmt = new_dt.strftime("%H:%M")

    msg_tutor = await bot.send_message(
        TUTOR_ID,
        f"📍 <b>Запрос на перенос занятия!</b>\n\n"
        f"👤 Ученик: {esc(student_name)}\n"
        f"📚 Класс: {esc(student_class)}\n"
        f"📖 Предмет: {esc(subject)}\n"
        f"📅 Новая дата: {date_str}\n"
        f"⏰ Новое время: {time_fmt}",
        reply_markup=tutor_reschedule_confirm_keyboard(reschedule_id),
        parse_mode="HTML",
    )
    await log_message(TUTOR_ID, msg_tutor.message_id)

    await callback.message.edit_text(
        f"✅ Запрос на перенос отправлен!\n\n"
        f"Репетитор рассмотрит ваш запрос.\n"
        f"Новое время: {date_str} {time_fmt}",
        reply_markup=InlineKeyboardMarkup(
            inline_keyboard=[
                [InlineKeyboardButton(text="📌 В главное меню", callback_data="back_to_menu")]
            ]
        ),
        parse_mode="HTML",
    )
    await state.clear()
    await callback.answer()


# ============================================================================
# ПОДТВЕРЖДЕНИЕ ПРИСУТСТВИЯ ПО НАПОМИНАНИЮ
# ============================================================================

@safe_handler
async def reminder_confirm_handler(callback: types.CallbackQuery, bot: Bot) -> None:
    lesson_id = callback.data.replace("reminder_confirm_", "", 1)
    confirmed = load_data("confirmed_lessons")

    if lesson_id not in confirmed:
        await callback.answer("❌ Занятие не найдено.", show_alert=True)
        return

    lesson = confirmed[lesson_id]
    if lesson.get("student_id") != callback.from_user.id:
        await callback.answer("⛔ Это не ваше занятие.", show_alert=True)
        return

    if lesson.get("student_confirmed"):
        await callback.answer("Вы уже подтвердили занятие!")
        return

    confirmed[lesson_id]["student_confirmed"] = True
    await save_data("confirmed_lessons", confirmed)

    dt = parse_lesson_datetime(lesson.get("lesson_datetime", ""))
    date_str = dt.strftime("%d.%m.%Y") if dt else lesson.get("date_str", "??.??.????")
    time_str = dt.strftime("%H:%M") if dt else lesson.get("time", "??:??")
    subject = esc(lesson.get("subject", "Занятие"))
    student_name = esc(lesson.get("student_name", "Ученик"))

    link_block = (
        f"\n🔗 Ссылка для подключения:\n{LESSON_LINK}" if LESSON_LINK else ""
    )

    await callback.message.edit_text(
        f"⏰ <b>Напоминание о занятии</b>\n\n"
        f"Предмет: {subject}\n"
        f"Дата: {date_str}\n"
        f"Время: {time_str}"
        f"{link_block}\n\n"
        f"✅ <b>Вы подтвердили, что будете на занятии!</b>",
        parse_mode="HTML",
        reply_markup=None,
        disable_web_page_preview=True,
    )

    msg_tutor = await bot.send_message(
        TUTOR_ID,
        f"✅ Ученик {student_name} подтвердил(а), что будет на занятии "
        f"({date_str} в {time_str}, {subject}).",
        parse_mode="HTML",
        reply_markup=persistent_menu_keyboard(),
    )
    await log_message(TUTOR_ID, msg_tutor.message_id)
    await callback.answer("✅ Спасибо за подтверждение!")


# ============================================================================
# ОТМЕНА ЗАНЯТИЯ
# ============================================================================

@safe_handler
async def cancel_lesson_handler(
    callback: types.CallbackQuery, state: FSMContext
) -> None:
    lessons = get_student_lessons(callback.from_user.id, only_upcoming=True)
    if not lessons:
        await callback.message.edit_text(
            "❌ У вас пока нет предстоящих занятий для отмены.",
            reply_markup=InlineKeyboardMarkup(
                inline_keyboard=[
                    [InlineKeyboardButton(text="⬅️ Вернуться в меню", callback_data="back_to_menu")]
                ]
            ),
        )
        await callback.answer()
        return

    await state.set_state(CancelLessonStates.choosing_lesson)
    await callback.message.edit_text(
        "❌ Выберите занятие для отмены:",
        reply_markup=lessons_list_keyboard(lessons, "cancel_pick", for_tutor=False),
    )
    await callback.answer()


@safe_handler
async def cancel_pick_handler(
    callback: types.CallbackQuery, state: FSMContext, bot: Bot
) -> None:
    lesson_id = callback.data.replace("cancel_pick_", "", 1)
    confirmed = load_data("confirmed_lessons")

    if lesson_id not in confirmed or confirmed[lesson_id].get("student_id") != callback.from_user.id:
        await callback.answer("❌ Занятие не найдено.", show_alert=True)
        return

    lesson = confirmed[lesson_id]
    student_id = callback.from_user.id
    student_info = get_student_info(student_id)

    if not student_info:
        student_name = lesson.get("student_name", "Ученик")
        student_class = lesson.get("student_class", "")
        await cache_student_info(student_id, student_name, student_class)
    else:
        student_name = student_info["name"]
        student_class = student_info["grade"]

    cancel_id = create_request_id()
    pending_cancels = load_data("pending_cancels")
    pending_cancels[cancel_id] = {
        "lesson_id": lesson_id,
        "student_id": student_id,
        "student_name": student_name,
        "student_class": student_class,
        "subject": lesson["subject"],
        "lesson_datetime": lesson["lesson_datetime"],
        "timestamp": datetime.now(tz=MSK_TIMEZONE).isoformat(),
        "status": "pending",
    }
    await save_data("pending_cancels", pending_cancels)

    lesson_dt = parse_lesson_datetime(lesson["lesson_datetime"])
    date_str = lesson_dt.strftime("%d.%m.%Y") if lesson_dt else "??.??.????"
    time_fmt = lesson_dt.strftime("%H:%M") if lesson_dt else "??:??"

    msg_tutor = await bot.send_message(
        TUTOR_ID,
        f"📋 <b>Запрос на отмену занятия!</b>\n\n"
        f"👤 Ученик: {esc(student_name)}\n"
        f"📚 Класс: {esc(student_class)}\n"
        f"📖 Предмет: {esc(lesson['subject'])}\n"
        f"📅 Дата: {date_str}\n"
        f"⏰ Время: {time_fmt}",
        reply_markup=tutor_cancel_confirm_keyboard(cancel_id),
        parse_mode="HTML",
    )
    await log_message(TUTOR_ID, msg_tutor.message_id)

    await callback.message.edit_text(
        "✅ Запрос на отмену отправлен!\n\nРепетитор рассмотрит ваш запрос.",
        reply_markup=InlineKeyboardMarkup(
            inline_keyboard=[
                [InlineKeyboardButton(text="📌 В главное меню", callback_data="back_to_menu")]
            ]
        ),
        parse_mode="HTML",
    )
    await state.clear()
    await callback.answer()


# ============================================================================
# ОТВЕТ УЧЕНИКА НА ПРОСЬБУ РЕПЕТИТОРА О ПЕРЕНОСЕ
# ============================================================================

@safe_handler
async def student_reschedule_agree_handler(
    callback: types.CallbackQuery, bot: Bot
) -> None:
    reschedule_id = callback.data.replace("student_reschedule_agree_", "", 1)
    pending_tr = load_data("pending_tutor_reschedules")

    if reschedule_id not in pending_tr:
        await callback.answer("❌ Запрос не найден или уже обработан.", show_alert=True)
        return

    reschedule = pending_tr[reschedule_id]
    if reschedule.get("student_id") != callback.from_user.id:
        await callback.answer("⛔ Это не ваш запрос.", show_alert=True)
        return

    lesson_id = reschedule["lesson_id"]
    student_name = reschedule["student_name"]
    new_dt = parse_lesson_datetime(reschedule["new_lesson_datetime"])
    if not new_dt:
        await callback.answer("❌ Некорректная дата.", show_alert=True)
        return

    if is_datetime_booked(new_dt, exclude_lesson_id=lesson_id):
        await callback.answer(
            "❌ К сожалению, это время уже заняли. Свяжитесь с репетитором.",
            show_alert=True,
        )
        return

    confirmed = load_data("confirmed_lessons")
    if lesson_id in confirmed:
        confirmed[lesson_id]["lesson_datetime"] = new_dt.isoformat()
        confirmed[lesson_id]["date_str"] = new_dt.strftime("%d.%m.%Y")
        confirmed[lesson_id]["time"] = new_dt.strftime("%H:%M")
        confirmed[lesson_id]["reminder_sent"] = False
        confirmed[lesson_id]["student_confirmed"] = False
        confirmed[lesson_id].pop("conflict_notified_for", None)
        await save_data("confirmed_lessons", confirmed)

    del pending_tr[reschedule_id]
    await save_data("pending_tutor_reschedules", pending_tr)

    date_str = new_dt.strftime("%d.%m.%Y")
    time_fmt = new_dt.strftime("%H:%M")

    msg_tutor = await bot.send_message(
        TUTOR_ID,
        f"✅ Ученик {esc(student_name)} согласился на перенос!\n\n"
        f"📅 Дата: {date_str}\n"
        f"⏰ Время: {time_fmt}",
        parse_mode="HTML",
        reply_markup=persistent_menu_keyboard(),
    )
    await log_message(TUTOR_ID, msg_tutor.message_id)

    await callback.message.edit_text(
        f"✅ Вы согласились на перенос занятия!\n\n"
        f"📅 Новая дата: {date_str}\n"
        f"⏰ Новое время: {time_fmt}\n\n"
        f"Репетитор был уведомлен.",
        reply_markup=InlineKeyboardMarkup(
            inline_keyboard=[
                [InlineKeyboardButton(text="📌 В главное меню", callback_data="back_to_menu")]
            ]
        ),
    )
    await callback.answer("✅ Вы согласились на перенос")


@safe_handler
async def student_reschedule_decline_handler(
    callback: types.CallbackQuery, bot: Bot
) -> None:
    reschedule_id = callback.data.replace("student_reschedule_decline_", "", 1)
    pending_tr = load_data("pending_tutor_reschedules")

    if reschedule_id not in pending_tr:
        await callback.answer("❌ Запрос не найден или уже обработан.", show_alert=True)
        return

    reschedule = pending_tr[reschedule_id]
    if reschedule.get("student_id") != callback.from_user.id:
        await callback.answer("⛔ Это не ваш запрос.", show_alert=True)
        return

    student_name = reschedule["student_name"]
    del pending_tr[reschedule_id]
    await save_data("pending_tutor_reschedules", pending_tr)

    msg_tutor = await bot.send_message(
        TUTOR_ID,
        f"❌ Ученик {esc(student_name)} не согласился на перенос занятия.",
        parse_mode="HTML",
        reply_markup=persistent_menu_keyboard(),
    )
    await log_message(TUTOR_ID, msg_tutor.message_id)

    await callback.message.edit_text(
        "❌ Вы отклонили просьбу о переносе.\n\nРепетитор был уведомлен.",
        reply_markup=InlineKeyboardMarkup(
            inline_keyboard=[
                [InlineKeyboardButton(text="📌 В главное меню", callback_data="back_to_menu")]
            ]
        ),
    )
    await callback.answer("❌ Вы отклонили просьбу")
