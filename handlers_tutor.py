# -*- coding: utf-8 -*-

from datetime import datetime

from aiogram import Bot, types
from aiogram.fsm.context import FSMContext
from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup

from config import DAYS_RU, MSK_TIMEZONE, TUTOR_ID
from keyboards import (
    build_days_view,
    conflict_student_keyboard,
    create_time_keyboard,
    lessons_list_keyboard,
    persistent_menu_keyboard,
    schedule_edit_keyboard,
)
from storage import load_data, save_data
from tasks import log_message
from utils import (
    BroadcastMessageStates,
    InteractiveScheduleStates,
    TutorRescheduleStates,
    cache_student_info,
    create_request_id,
    esc,
    find_conflicting_lessons,
    format_schedule_for_preview,
    generate_time_slots,
    get_all_students,
    get_available_times,
    get_lesson_datetime,
    get_lesson_week_offset,
    get_tutor_lessons,
    get_week_key,
    get_week_label,
    get_week_period_str,
    get_week_schedule,
    is_datetime_booked,
    is_slot_in_past,
    parse_lesson_datetime,
    parse_time_input,
    prune_old_schedules,
    safe_handler,
)


async def _ensure_tutor(callback: types.CallbackQuery) -> bool:
    if callback.from_user.id != TUTOR_ID:
        await callback.answer("⛔ Доступно только репетитору.", show_alert=True)
        return False
    return True


# ============================================================================
# ПОДТВЕРЖДЕНИЕ / ОТКЛОНЕНИЕ НОВОЙ ЗАЯВКИ
# ============================================================================

@safe_handler
async def confirm_request_handler(callback: types.CallbackQuery, bot: Bot) -> None:
    if not await _ensure_tutor(callback):
        return

    request_id = callback.data.replace("confirm_", "", 1)
    pending = load_data("pending_requests")

    if request_id not in pending:
        await callback.answer("❌ Запрос не найден или уже обработан.", show_alert=True)
        return

    req = pending[request_id]
    lesson_dt = parse_lesson_datetime(req["lesson_datetime"])
    if not lesson_dt:
        await callback.answer("❌ Некорректная дата в запросе.", show_alert=True)
        return

    if is_datetime_booked(lesson_dt):
        await callback.answer(
            "❌ Это время уже занято другим занятием! Нажмите «Отклонить», чтобы уведомить ученика.",
            show_alert=True,
        )
        return

    student_id = req["student_id"]
    student_name = req["student_name"]
    student_class = req["student_class"]
    subject = req["subject"]

    await cache_student_info(student_id, student_name, student_class)

    confirmed = load_data("confirmed_lessons")
    lesson_id = create_request_id()
    confirmed[lesson_id] = {
        "student_id": student_id,
        "student_name": student_name,
        "student_class": student_class,
        "subject": subject,
        "lesson_datetime": lesson_dt.isoformat(),
        "date_str": lesson_dt.strftime("%d.%m.%Y"),
        "time": lesson_dt.strftime("%H:%M"),
        "status": "confirmed",
        "reminder_sent": False,
        "student_confirmed": False,
        "timestamp": datetime.now(tz=MSK_TIMEZONE).isoformat(),
    }
    await save_data("confirmed_lessons", confirmed)

    del pending[request_id]
    await save_data("pending_requests", pending)

    date_str = lesson_dt.strftime("%d.%m.%Y")
    time_fmt = lesson_dt.strftime("%H:%M")

    msg_student = await bot.send_message(
        student_id,
        f"✅ <b>Ваш запрос подтвержден!</b>\n\n"
        f"📅 Дата: {date_str}\n"
        f"⏰ Время: {time_fmt}\n"
        f"📖 Предмет: {esc(subject)}",
        reply_markup=persistent_menu_keyboard(),
        parse_mode="HTML",
    )
    await log_message(student_id, msg_student.message_id)

    await callback.message.edit_text(
        f"✅ Запрос подтвержден!\n\n"
        f"Ученик {esc(student_name)} ({esc(student_class)}) был уведомлен.",
        parse_mode="HTML",
    )
    await callback.answer("✅ Запрос подтвержден")


@safe_handler
async def reject_request_handler(callback: types.CallbackQuery, bot: Bot) -> None:
    if not await _ensure_tutor(callback):
        return

    request_id = callback.data.replace("reject_", "", 1)
    pending = load_data("pending_requests")

    if request_id not in pending:
        await callback.answer("❌ Запрос не найден или уже обработан.", show_alert=True)
        return

    req = pending[request_id]
    student_id = req["student_id"]
    student_name = req["student_name"]

    del pending[request_id]
    await save_data("pending_requests", pending)

    msg_student = await bot.send_message(
        student_id,
        "❌ <b>Ваш запрос отклонен</b>\n\n"
        "Репетитор не сможет провести занятие в выбранное время.\n"
        "Пожалуйста, выберите другое время.",
        reply_markup=persistent_menu_keyboard(),
        parse_mode="HTML",
    )
    await log_message(student_id, msg_student.message_id)

    await callback.message.edit_text(
        f"❌ Запрос отклонен!\n\nУченик {esc(student_name)} был уведомлен.",
        parse_mode="HTML",
    )
    await callback.answer("❌ Запрос отклонен")


# ============================================================================
# ПОДТВЕРЖДЕНИЕ / ОТКЛОНЕНИЕ ПЕРЕНОСА ОТ УЧЕНИКА
# ============================================================================

@safe_handler
async def confirm_reschedule_handler(callback: types.CallbackQuery, bot: Bot) -> None:
    if not await _ensure_tutor(callback):
        return

    reschedule_id = callback.data.replace("confirm_reschedule_", "", 1)
    pending_reschedules = load_data("pending_reschedules")

    if reschedule_id not in pending_reschedules:
        await callback.answer("❌ Запрос не найден или уже обработан.", show_alert=True)
        return

    reschedule = pending_reschedules[reschedule_id]
    lesson_id = reschedule["lesson_id"]
    student_id = reschedule["student_id"]
    student_name = reschedule["student_name"]
    student_class = reschedule["student_class"]
    subject = reschedule["subject"]
    new_dt = parse_lesson_datetime(reschedule["new_lesson_datetime"])

    if not new_dt:
        await callback.answer("❌ Некорректная дата.", show_alert=True)
        return

    if is_datetime_booked(new_dt, exclude_lesson_id=lesson_id):
        await callback.answer(
            "❌ Это время уже занято другим занятием! Нажмите «Отклонить», чтобы уведомить ученика.",
            show_alert=True,
        )
        return

    await cache_student_info(student_id, student_name, student_class)

    confirmed = load_data("confirmed_lessons")
    if lesson_id in confirmed:
        confirmed[lesson_id]["lesson_datetime"] = new_dt.isoformat()
        confirmed[lesson_id]["date_str"] = new_dt.strftime("%d.%m.%Y")
        confirmed[lesson_id]["time"] = new_dt.strftime("%H:%M")
        confirmed[lesson_id]["reminder_sent"] = False
        confirmed[lesson_id]["student_confirmed"] = False
        confirmed[lesson_id].pop("conflict_notified_for", None)
        await save_data("confirmed_lessons", confirmed)

    del pending_reschedules[reschedule_id]
    await save_data("pending_reschedules", pending_reschedules)

    date_str = new_dt.strftime("%d.%m.%Y")
    time_fmt = new_dt.strftime("%H:%M")

    msg_student = await bot.send_message(
        student_id,
        f"✅ <b>Ваш запрос на перенос подтвержден!</b>\n\n"
        f"📅 Новая дата: {date_str}\n"
        f"⏰ Новое время: {time_fmt}\n"
        f"📖 Предмет: {esc(subject)}",
        reply_markup=persistent_menu_keyboard(),
        parse_mode="HTML",
    )
    await log_message(student_id, msg_student.message_id)

    await callback.message.edit_text(
        f"✅ Перенос подтвержден!\n\n"
        f"Ученик {esc(student_name)} ({esc(student_class)}) был уведомлен.",
        parse_mode="HTML",
    )
    await callback.answer("✅ Перенос подтвержден")


@safe_handler
async def reject_reschedule_handler(callback: types.CallbackQuery, bot: Bot) -> None:
    if not await _ensure_tutor(callback):
        return

    reschedule_id = callback.data.replace("reject_reschedule_", "", 1)
    pending_reschedules = load_data("pending_reschedules")

    if reschedule_id not in pending_reschedules:
        await callback.answer("❌ Запрос не найден или уже обработан.", show_alert=True)
        return

    reschedule = pending_reschedules[reschedule_id]
    student_id = reschedule["student_id"]
    student_name = reschedule["student_name"]

    del pending_reschedules[reschedule_id]
    await save_data("pending_reschedules", pending_reschedules)

    msg_student = await bot.send_message(
        student_id,
        "❌ <b>Запрос на перенос отклонен</b>\n\n"
        "Репетитор не может перенести занятие на это время.\n"
        "Пожалуйста, выберите другое время.",
        reply_markup=persistent_menu_keyboard(),
        parse_mode="HTML",
    )
    await log_message(student_id, msg_student.message_id)

    await callback.message.edit_text(
        f"❌ Перенос отклонен!\n\nУченик {esc(student_name)} был уведомлен.",
        parse_mode="HTML",
    )
    await callback.answer("❌ Перенос отклонен")


# ============================================================================
# ПОДТВЕРЖДЕНИЕ / ОТКЛОНЕНИЕ ОТМЕНЫ
# ============================================================================

@safe_handler
async def confirm_cancel_handler(callback: types.CallbackQuery, bot: Bot) -> None:
    if not await _ensure_tutor(callback):
        return

    cancel_id = callback.data.replace("confirm_cancel_", "", 1)
    pending_cancels = load_data("pending_cancels")

    if cancel_id not in pending_cancels:
        await callback.answer("❌ Запрос не найден или уже обработан.", show_alert=True)
        return

    cancel = pending_cancels[cancel_id]
    lesson_id = cancel["lesson_id"]
    student_id = cancel["student_id"]
    student_name = cancel["student_name"]

    confirmed = load_data("confirmed_lessons")
    if lesson_id in confirmed:
        del confirmed[lesson_id]
        await save_data("confirmed_lessons", confirmed)

    del pending_cancels[cancel_id]
    await save_data("pending_cancels", pending_cancels)

    msg_student = await bot.send_message(
        student_id,
        "✅ <b>Ваша отмена подтверждена!</b>\n\nЗанятие было отменено.",
        reply_markup=persistent_menu_keyboard(),
        parse_mode="HTML",
    )
    await log_message(student_id, msg_student.message_id)

    await callback.message.edit_text(
        f"✅ Отмена подтверждена!\n\nУченик {esc(student_name)} был уведомлен.",
        parse_mode="HTML",
    )
    await callback.answer("✅ Отмена подтверждена")


@safe_handler
async def reject_cancel_handler(callback: types.CallbackQuery, bot: Bot) -> None:
    if not await _ensure_tutor(callback):
        return

    cancel_id = callback.data.replace("reject_cancel_", "", 1)
    pending_cancels = load_data("pending_cancels")

    if cancel_id not in pending_cancels:
        await callback.answer("❌ Запрос не найден или уже обработан.", show_alert=True)
        return

    cancel = pending_cancels[cancel_id]
    student_id = cancel["student_id"]
    student_name = cancel["student_name"]

    del pending_cancels[cancel_id]
    await save_data("pending_cancels", pending_cancels)

    msg_student = await bot.send_message(
        student_id,
        "❌ <b>Запрос на отмену отклонен</b>\n\n"
        "Занятие остается в расписании.\n"
        "Если у вас возникли проблемы, свяжитесь с репетитором.",
        reply_markup=persistent_menu_keyboard(),
        parse_mode="HTML",
    )
    await log_message(student_id, msg_student.message_id)

    await callback.message.edit_text(
        f"❌ Отмена отклонена!\n\nУченик {esc(student_name)} был уведомлен.",
        parse_mode="HTML",
    )
    await callback.answer("❌ Отмена отклонена")


# ============================================================================
# ПРОСЬБА О ПЕРЕНОСЕ ОТ РЕПЕТИТОРА
# ============================================================================

@safe_handler
async def tutor_reschedule_request_handler(
    callback: types.CallbackQuery, state: FSMContext
) -> None:
    if not await _ensure_tutor(callback):
        return

    lessons = get_tutor_lessons(only_upcoming=True)
    if not lessons:
        await callback.message.edit_text(
            "❌ У вас нет предстоящих занятий для переноса.",
            reply_markup=InlineKeyboardMarkup(
                inline_keyboard=[
                    [InlineKeyboardButton(text="⬅️ Вернуться в меню", callback_data="back_to_menu")]
                ]
            ),
        )
        await callback.answer()
        return

    await state.set_state(TutorRescheduleStates.choosing_lesson)
    await callback.message.edit_text(
        "📅 Выберите занятие, которое нужно перенести:",
        reply_markup=lessons_list_keyboard(lessons, "tutor_reschedule_pick", for_tutor=True),
    )
    await callback.answer()


@safe_handler
async def tutor_reschedule_pick_handler(
    callback: types.CallbackQuery, state: FSMContext
) -> None:
    if not await _ensure_tutor(callback):
        return

    lesson_id = callback.data.replace("tutor_reschedule_pick_", "", 1)
    confirmed = load_data("confirmed_lessons")

    if lesson_id not in confirmed:
        await callback.answer("❌ Занятие не найдено.", show_alert=True)
        return

    lesson = confirmed[lesson_id]
    lesson_dt = parse_lesson_datetime(lesson.get("lesson_datetime", ""))
    week_offset = get_lesson_week_offset(lesson_dt) if lesson_dt else 0

    await state.update_data(
        tutor_reschedule_lesson_id=lesson_id,
        tutor_reschedule_student_id=lesson.get("student_id"),
        tutor_reschedule_student_name=lesson.get("student_name", ""),
        tutor_reschedule_subject=lesson.get("subject", ""),
        day_prefix="tutor_reschedule_day_",
        week_offset=week_offset,
    )
    await state.set_state(TutorRescheduleStates.waiting_for_new_time)

    schedule = get_week_schedule(week_offset)
    text, kb = build_days_view("tutor_reschedule_day_", week_offset, schedule)
    header = (
        f"Перенос для <b>{esc(lesson.get('student_name', ''))}</b> "
        f"({esc(lesson.get('subject', ''))})\n"
    )
    await callback.message.edit_text(header + text, reply_markup=kb, parse_mode="HTML")
    await callback.answer()


@safe_handler
async def tutor_reschedule_day_handler(
    callback: types.CallbackQuery, state: FSMContext
) -> None:
    if not await _ensure_tutor(callback):
        return

    day_name = callback.data.replace("tutor_reschedule_day_", "", 1)
    week_offset = (await state.get_data()).get("week_offset", 0)
    schedule = get_week_schedule(week_offset)
    times = get_available_times(day_name, schedule, week_offset)

    if not times:
        await callback.answer(
            "❌ На этот день нет доступных свободных слотов", show_alert=True
        )
        return

    kb = create_time_keyboard(times, day_name, "tutor_reschedule_confirm")
    kb.inline_keyboard.append(
        [InlineKeyboardButton(text="⬅️ Назад к дням", callback_data=f"switch_week_{week_offset}")]
    )
    await callback.message.edit_text("⏰ Выберите новое время:", reply_markup=kb)
    await callback.answer()


@safe_handler
async def tutor_reschedule_confirm_handler(
    callback: types.CallbackQuery, state: FSMContext, bot: Bot
) -> None:
    if not await _ensure_tutor(callback):
        return

    parts = callback.data.split("_")
    day_name = parts[3]
    time_str = "_".join(parts[4:])

    data = await state.get_data()
    week_offset = data.get("week_offset", 0)
    lesson_id = data.get("tutor_reschedule_lesson_id")
    student_id = data.get("tutor_reschedule_student_id")
    student_name = data.get("tutor_reschedule_student_name", "Ученик")
    subject = data.get("tutor_reschedule_subject", "Занятие")

    if not lesson_id or not student_id:
        await callback.answer(
            "⚠️ Сессия устарела. Начните перенос заново из меню.", show_alert=True
        )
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

    reschedule_id = create_request_id()
    pending_tr = load_data("pending_tutor_reschedules")
    pending_tr[reschedule_id] = {
        "lesson_id": lesson_id,
        "student_id": student_id,
        "student_name": student_name,
        "subject": subject,
        "new_lesson_datetime": new_dt.isoformat(),
        "timestamp": datetime.now(tz=MSK_TIMEZONE).isoformat(),
        "status": "pending",
    }
    await save_data("pending_tutor_reschedules", pending_tr)

    date_str = new_dt.strftime("%d.%m.%Y")
    time_fmt = new_dt.strftime("%H:%M")

    kb_student = InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="✅ Согласен",
                    callback_data=f"student_reschedule_agree_{reschedule_id}",
                )
            ],
            [
                InlineKeyboardButton(
                    text="❌ Не согласен",
                    callback_data=f"student_reschedule_decline_{reschedule_id}",
                )
            ],
        ]
    )

    msg_student = await bot.send_message(
        student_id,
        f"📬 <b>Просьба о переносе занятия</b>\n\n"
        f"Репетитор просит перенести занятие:\n\n"
        f"📖 Предмет: {esc(subject)}\n"
        f"📅 Новая дата: {date_str}\n"
        f"⏰ Новое время: {time_fmt}\n\n"
        f"Вы согласны на перенос?",
        reply_markup=kb_student,
        parse_mode="HTML",
    )
    await log_message(student_id, msg_student.message_id)

    await callback.message.edit_text(
        f"✅ Просьба отправлена ученику {esc(student_name)}!\n\n"
        f"Ожидаем ответа на предложенное время:\n"
        f"{date_str} в {time_fmt}",
        parse_mode="HTML",
        reply_markup=InlineKeyboardMarkup(
            inline_keyboard=[
                [InlineKeyboardButton(text="📌 В главное меню", callback_data="back_to_menu")]
            ]
        ),
    )
    await state.clear()
    await callback.answer()


# ============================================================================
# РАССЫЛКА ВСЕМ УЧЕНИКАМ
# ============================================================================

@safe_handler
async def broadcast_message_handler(
    callback: types.CallbackQuery, state: FSMContext
) -> None:
    if not await _ensure_tutor(callback):
        return

    await state.set_state(BroadcastMessageStates.waiting_for_message)
    await callback.message.edit_text(
        "📝 Напишите сообщение для всех учеников:\n\n(Нажмите /cancel для отмены)",
        reply_markup=InlineKeyboardMarkup(
            inline_keyboard=[
                [InlineKeyboardButton(text="❌ Отменить", callback_data="back_to_menu")]
            ]
        ),
    )
    await callback.answer()


async def broadcast_text_handler(
    message: types.Message, state: FSMContext, bot: Bot
) -> None:
    if message.from_user.id != TUTOR_ID:
        return
    if not message.text:
        await message.answer("❌ Пожалуйста, отправьте текст сообщения.")
        return

    text = message.text.strip()
    if not text:
        await message.answer("❌ Пожалуйста, введите текст сообщения.")
        return

    students = get_all_students()
    if not students:
        await message.answer(
            "❌ У вас нет учеников для уведомления.",
            reply_markup=persistent_menu_keyboard(),
        )
        await state.clear()
        return

    sent_count = 0
    failed_count = 0
    safe_text = esc(text)

    for student_id in students:
        try:
            msg_student = await bot.send_message(
                student_id,
                f"📢 <b>Сообщение от репетитора</b>\n\n{safe_text}",
                parse_mode="HTML",
                reply_markup=persistent_menu_keyboard(),
            )
            await log_message(student_id, msg_student.message_id)
            sent_count += 1
        except Exception as e:
            print(f"⚠️ Ошибка при отправке ученику {student_id}: {e}")
            failed_count += 1

    msg_result = await message.answer(
        f"✅ Сообщение отправлено!\n\n"
        f"✉️ Успешно отправлено: {sent_count}\n"
        f"❌ Ошибок: {failed_count}",
        reply_markup=persistent_menu_keyboard(),
    )
    await log_message(message.from_user.id, msg_result.message_id)
    await state.clear()


# ============================================================================
# РЕДАКТИРОВАНИЕ РАСПИСАНИЯ ПО НЕДЕЛЯМ + АВТОУВЕДОМЛЕНИЯ О КОНФЛИКТАХ
# ============================================================================

async def _show_schedule_editor(
    callback: types.CallbackQuery, state: FSMContext, week_offset: int
) -> None:
    data = await state.get_data()
    drafts = dict(data.get("edit_drafts", {}))
    week_key = get_week_key(week_offset)

    if week_key not in drafts:
        drafts[week_key] = get_week_schedule(week_offset)

    await state.update_data(edit_week_offset=week_offset, edit_drafts=drafts)
    await state.set_state(InteractiveScheduleStates.choosing_day)

    text = (
        format_schedule_for_preview(drafts[week_key], week_offset)
        + "\nВыберите день для редактирования:"
    )
    try:
        await callback.message.edit_text(
            text,
            reply_markup=schedule_edit_keyboard(week_offset),
            parse_mode="HTML",
        )
    except Exception as e:
        if "message is not modified" not in str(e).lower():
            raise
    await callback.answer()


@safe_handler
async def edit_schedule_button_handler(
    callback: types.CallbackQuery, state: FSMContext
) -> None:
    if not await _ensure_tutor(callback):
        return
    await state.update_data(edit_drafts={})
    await _show_schedule_editor(callback, state, week_offset=0)


@safe_handler
async def edit_schedule_week_handler(
    callback: types.CallbackQuery, state: FSMContext
) -> None:
    if not await _ensure_tutor(callback):
        return
    week_offset = int(callback.data.replace("edit_week_", "", 1))
    await _show_schedule_editor(callback, state, week_offset=week_offset)


@safe_handler
async def back_to_schedule_menu_handler(
    callback: types.CallbackQuery, state: FSMContext
) -> None:
    if not await _ensure_tutor(callback):
        return
    week_offset = (await state.get_data()).get("edit_week_offset", 0)
    await _show_schedule_editor(callback, state, week_offset=week_offset)


@safe_handler
async def interactive_day_select_handler(
    callback: types.CallbackQuery, state: FSMContext
) -> None:
    if not await _ensure_tutor(callback):
        return

    day_name = callback.data.replace("iday_", "", 1)
    day_ru = DAYS_RU.get(day_name, day_name)
    data = await state.get_data()
    week_offset = data.get("edit_week_offset", 0)
    label = get_week_label(week_offset)
    period = get_week_period_str(week_offset)

    await state.update_data(current_day=day_name)
    await state.set_state(InteractiveScheduleStates.waiting_for_start_time)

    await callback.message.edit_text(
        f"📅 <b>{day_ru}</b> ({label}, {period})\n"
        f"Введите начальное время для {day_ru}:\n"
        f"(Например: 19:30, 18 или 18:00)\n"
        f"Или напишите 'нет', чтобы закрыть этот день",
        reply_markup=InlineKeyboardMarkup(
            inline_keyboard=[
                [
                    InlineKeyboardButton(
                        text="⬅️ Вернуться в меню расписания",
                        callback_data="back_to_schedule_menu",
                    )
                ]
            ]
        ),
        parse_mode="HTML",
    )
    await callback.answer()


async def interactive_time_input_handler(
    message: types.Message, state: FSMContext
) -> None:
    if message.from_user.id != TUTOR_ID:
        return
    if not message.text:
        await message.answer("❌ Пожалуйста, отправьте время текстом.")
        return

    data = await state.get_data()
    day_name = data.get("current_day")
    week_offset = data.get("edit_week_offset", 0)
    week_key = get_week_key(week_offset)
    drafts = dict(data.get("edit_drafts", {}))

    if not day_name:
        await message.answer("❌ Ошибка: день не выбран.")
        return

    day_ru = DAYS_RU.get(day_name, day_name)
    if week_key not in drafts:
        drafts[week_key] = get_week_schedule(week_offset)

    time_input = parse_time_input(message.text)
    if time_input == "invalid":
        await message.answer(
            "❌ Неправильный формат времени. Примеры: 19:30, 18, 18:00 или «нет»."
        )
        return

    if time_input is None:
        drafts[week_key][day_name] = "нет"
        status_line = f"❌ На <b>{day_ru}</b> теперь нет занятий\n\n"
    else:
        start_h, start_m = time_input
        slots = generate_time_slots(start_h, start_m)
        drafts[week_key][day_name] = slots
        slots_str = ", ".join(slots) if slots else "нет подходящих слотов до 21:00"
        status_line = f"✅ Для <b>{day_ru}</b> установлены слоты: {slots_str}\n\n"

    await state.update_data(edit_drafts=drafts)
    await state.set_state(InteractiveScheduleStates.choosing_day)

    text = status_line + format_schedule_for_preview(drafts[week_key], week_offset)
    msg = await message.answer(
        text, reply_markup=schedule_edit_keyboard(week_offset), parse_mode="HTML"
    )
    await log_message(message.from_user.id, msg.message_id)


@safe_handler
async def interactive_save_handler(
    callback: types.CallbackQuery, state: FSMContext, bot: Bot
) -> None:
    if not await _ensure_tutor(callback):
        return

    data = await state.get_data()
    week_offset = data.get("edit_week_offset", 0)
    week_key = get_week_key(week_offset)
    drafts = dict(data.get("edit_drafts", {}))
    week_schedule = drafts.get(week_key)

    if week_schedule is None:
        week_schedule = get_week_schedule(week_offset)

    all_schedules = load_data("schedule")
    all_schedules[week_key] = week_schedule
    all_schedules = prune_old_schedules(all_schedules, keep_weeks_back=3)
    await save_data("schedule", all_schedules)

    # Проверяем будущие подтверждённые занятия на этой неделе
    to_notify, already_notified, cleared_old = find_conflicting_lessons(
        week_offset, week_schedule
    )

    confirmed = load_data("confirmed_lessons")
    confirmed_modified = cleared_old
    sent_count = 0
    failed_count = 0

    for lesson_id, lesson, lesson_dt, conflict_sig in to_notify:
        student_id = lesson.get("student_id")
        subject = esc(lesson.get("subject", "Занятие"))
        date_str = lesson_dt.strftime("%d.%m.%Y")
        time_fmt = lesson_dt.strftime("%H:%M")

        try:
            msg_student = await bot.send_message(
                student_id,
                f"⚠️ <b>Изменилось расписание</b>\n\n"
                f"Ваше занятие больше не попадает в доступные слоты на этой неделе:\n"
                f"📖 Предмет: {subject}\n"
                f"📅 Дата: {date_str}\n"
                f"⏰ Время: {time_fmt}\n\n"
                f"Пожалуйста, выберите другое удобное время:",
                reply_markup=conflict_student_keyboard(lesson_id),
                parse_mode="HTML",
            )
            await log_message(student_id, msg_student.message_id)
            sent_count += 1
        except Exception as e:
            print(f"⚠️ Не удалось уведомить ученика {student_id} о конфликте: {e}")
            failed_count += 1

        if lesson_id in confirmed:
            confirmed[lesson_id]["conflict_notified_for"] = conflict_sig
            confirmed_modified = True

    # Если для вернувшихся в сетку слотов нужно очистить прежний флаг
    if cleared_old:
        start_w, end_w = (
            parse_lesson_datetime(f"{week_key}T00:00:00+03:00"),
            None,
        )
        if start_w is not None:
            from datetime import timedelta

            end_w = start_w + timedelta(days=7)
            for lid, l_item in confirmed.items():
                dt = parse_lesson_datetime(l_item.get("lesson_datetime", ""))
                if not dt or not (start_w <= dt < end_w):
                    continue
                from config import DAYS_ORDER

                d_name = DAYS_ORDER[dt.weekday()]
                d_slots = week_schedule.get(d_name, [])
                norm = (
                    {str(s).strip() for s in d_slots if str(s).strip()}
                    if isinstance(d_slots, list)
                    else set()
                )
                if dt.strftime("%H:%M") in norm:
                    l_item.pop("conflict_notified_for", None)

    if confirmed_modified:
        await save_data("confirmed_lessons", confirmed)

    drafts.pop(week_key, None)
    await state.update_data(edit_drafts=drafts)
    await state.set_state(InteractiveScheduleStates.choosing_day)

    label = get_week_label(week_offset)
    period = get_week_period_str(week_offset)
    total_conflicts = len(to_notify) + already_notified

    summary = f"✅ <b>Расписание сохранено — {label} ({period})!</b>\n\n"
    if total_conflicts == 0:
        summary += "Все текущие записи на эту неделю попадают в выбранные слоты."
    else:
        summary += (
            f"⚠️ Найдено несовпадений с записями: {total_conflicts}\n"
            f"✉️ Новых уведомлений отправлено: {sent_count}\n"
        )
        if already_notified:
            summary += f"⏭️ Уже уведомлены ранее: {already_notified}\n"
        if failed_count:
            summary += f"❌ Не удалось доставить: {failed_count}\n"

    other_offset = 1 - week_offset
    other_label = (
        "📅 Настроить следующую неделю"
        if other_offset == 1
        else "📅 Перейти к текущей неделе"
    )
    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text=other_label, callback_data=f"edit_week_{other_offset}")],
            [InlineKeyboardButton(text="🛠 Редактировать эту неделю", callback_data=f"edit_week_{week_offset}")],
            [InlineKeyboardButton(text="⬅️ В главное меню", callback_data="back_to_menu")],
        ]
    )
    await callback.message.edit_text(summary, reply_markup=kb, parse_mode="HTML")
    await callback.answer("✅ Расписание сохранено")
