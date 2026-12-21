# -*- coding: utf-8 -*-

from typing import Dict, List, Tuple

from aiogram.types import (
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    KeyboardButton,
    ReplyKeyboardMarkup,
)

from config import DAYS_ORDER, DAYS_RU, SUBJECTS, TUTOR_ID
from utils import (
    get_available_times,
    get_week_dates,
    get_week_label,
    get_week_period_str,
    parse_lesson_datetime,
)


def main_menu_keyboard(user_id: int) -> InlineKeyboardMarkup:
    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="🎓 Первое занятие", callback_data="first_lesson")],
            [InlineKeyboardButton(text="📅 Повторное занятие", callback_data="repeat_lesson")],
            [InlineKeyboardButton(text="📍 Перенести занятие", callback_data="reschedule_lesson")],
            [InlineKeyboardButton(text="❌ Отменить занятие", callback_data="cancel_lesson")],
            [InlineKeyboardButton(text="📚 Мое расписание", callback_data="my_schedule")],
        ]
    )

    if user_id == TUTOR_ID:
        kb.inline_keyboard.append(
            [InlineKeyboardButton(text="🛠 Изменить расписание", callback_data="edit_schedule")]
        )
        kb.inline_keyboard.append(
            [InlineKeyboardButton(text="📬 Просьба о переносе", callback_data="tutor_reschedule_request")]
        )
        kb.inline_keyboard.append(
            [InlineKeyboardButton(text="📢 Уведомить всех", callback_data="broadcast_message")]
        )

    return kb


def persistent_menu_keyboard() -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup(
        keyboard=[[KeyboardButton(text="☰ Меню")]],
        resize_keyboard=True,
        one_time_keyboard=False,
    )


def subjects_keyboard_single() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text=s, callback_data=f"subject_single_{s}")]
            for s in SUBJECTS
        ]
    )


def tutor_confirm_keyboard(request_id: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="✅ Подтвердить", callback_data=f"confirm_{request_id}")],
            [InlineKeyboardButton(text="❌ Отклонить", callback_data=f"reject_{request_id}")],
        ]
    )


def tutor_reschedule_confirm_keyboard(reschedule_id: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="✅ Подтвердить", callback_data=f"confirm_reschedule_{reschedule_id}")],
            [InlineKeyboardButton(text="❌ Отклонить", callback_data=f"reject_reschedule_{reschedule_id}")],
        ]
    )


def tutor_cancel_confirm_keyboard(cancel_id: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="✅ Подтвердить", callback_data=f"confirm_cancel_{cancel_id}")],
            [InlineKeyboardButton(text="❌ Отклонить", callback_data=f"reject_cancel_{cancel_id}")],
        ]
    )


def create_time_keyboard(
    times: List[str], day_name: str, prefix: str = "confirm_time"
) -> InlineKeyboardMarkup:
    kb = InlineKeyboardMarkup(inline_keyboard=[])
    for t in times:
        time_str = str(t).strip()
        if not time_str:
            continue
        kb.inline_keyboard.append(
            [InlineKeyboardButton(text=time_str, callback_data=f"{prefix}_{day_name}_{time_str}")]
        )
    return kb


def lessons_list_keyboard(
    lessons: Dict, action_type: str = "reschedule", for_tutor: bool = True
) -> InlineKeyboardMarkup:
    kb = InlineKeyboardMarkup(inline_keyboard=[])

    for lesson_id, lesson in lessons.items():
        dt = parse_lesson_datetime(lesson.get("lesson_datetime", ""))
        if dt:
            date_short = dt.strftime("%d.%m")
            time_str = dt.strftime("%H:%M")
        else:
            date_short = str(lesson.get("date_str", "??.??"))
            time_str = str(lesson.get("time", "??:??"))

        if for_tutor:
            name = str(lesson.get("student_name", "Неизвестный")).strip()[:25]
            btn_text = f"{name} — {date_short} {time_str}"
        else:
            subject = str(lesson.get("subject", "Занятие")).strip()[:20]
            btn_text = f"{date_short} {time_str} — {subject}"

        kb.inline_keyboard.append(
            [InlineKeyboardButton(text=btn_text, callback_data=f"{action_type}_{lesson_id}")]
        )

    kb.inline_keyboard.append(
        [InlineKeyboardButton(text="⬅️ Вернуться в меню", callback_data="back_to_menu")]
    )
    return kb


def week_switch_button(callback_prefix: str, week_offset: int) -> InlineKeyboardButton:
    if week_offset == 0:
        return InlineKeyboardButton(
            text="Следующая неделя ➡️", callback_data=f"{callback_prefix}1"
        )
    return InlineKeyboardButton(
        text="⬅️ Текущая неделя", callback_data=f"{callback_prefix}0"
    )


def schedule_edit_keyboard(week_offset: int = 0) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(text="📅 Понедельник", callback_data="iday_Monday"),
                InlineKeyboardButton(text="📅 Вторник", callback_data="iday_Tuesday"),
            ],
            [
                InlineKeyboardButton(text="📅 Среда", callback_data="iday_Wednesday"),
                InlineKeyboardButton(text="📅 Четверг", callback_data="iday_Thursday"),
            ],
            [
                InlineKeyboardButton(text="📅 Пятница", callback_data="iday_Friday"),
                InlineKeyboardButton(text="📅 Суббота", callback_data="iday_Saturday"),
            ],
            [InlineKeyboardButton(text="📅 Воскресенье", callback_data="iday_Sunday")],
            [week_switch_button("edit_week_", week_offset)],
            [InlineKeyboardButton(text="✅ Сохранить расписание", callback_data="save_schedule")],
            [InlineKeyboardButton(text="⬅️ В главное меню", callback_data="back_to_menu")],
        ]
    )


def build_days_view(
    day_prefix: str,
    week_offset: int,
    schedule: Dict,
    cancel_callback: str = "back_to_menu",
) -> Tuple[str, InlineKeyboardMarkup]:
    week = get_week_dates(week_offset)
    buttons = []

    for day_name in DAYS_ORDER:
        times = get_available_times(day_name, schedule, week_offset)
        if times:
            _, date_str = week[day_name]
            buttons.append(
                [
                    InlineKeyboardButton(
                        text=f"{DAYS_RU[day_name]}, {date_str}",
                        callback_data=f"{day_prefix}{day_name}",
                    )
                ]
            )

    label = get_week_label(week_offset)
    period = get_week_period_str(week_offset)
    text = f"📅 <b>{label} ({period})</b>\n"
    if buttons:
        text += "Выберите день:"
    else:
        text += "На этой неделе пока нет свободных слотов."

    buttons.append([week_switch_button("switch_week_", week_offset)])
    buttons.append([InlineKeyboardButton(text="❌ Отменить", callback_data=cancel_callback)])

    return text, InlineKeyboardMarkup(inline_keyboard=buttons)


def reminder_student_keyboard(lesson_id: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="✅ Подтверждаю, буду",
                    callback_data=f"reminder_confirm_{lesson_id}",
                )
            ],
            [
                InlineKeyboardButton(
                    text="📍 Нужно перенести",
                    callback_data=f"direct_reschedule_{lesson_id}",
                )
            ],
        ]
    )


def conflict_student_keyboard(lesson_id: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="📍 Выбрать новое время",
                    callback_data=f"direct_reschedule_{lesson_id}",
                )
            ],
            [
                InlineKeyboardButton(
                    text="⬅️ В главное меню", callback_data="back_to_menu"
                )
            ],
        ]
    )
