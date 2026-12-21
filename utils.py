# -*- coding: utf-8 -*-

import functools
import html
import traceback
import uuid
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Tuple

from aiogram import types
from aiogram.fsm.state import State, StatesGroup

from config import (
    DAYS_ORDER,
    DAYS_RU,
    DEFAULT_SCHEDULE,
    MAX_WORK_HOUR,
    MAX_WORK_MINUTE,
    MONTHS_RU,
    MSK_TIMEZONE,
    SLOT_DURATION,
    TUTOR_ID,
)
from storage import STUDENT_CACHE, load_data, save_data


# ============================================================================
# СОСТОЯНИЯ (FSM)
# ============================================================================

class FirstLessonStates(StatesGroup):
    waiting_for_name = State()
    waiting_for_class = State()
    waiting_for_subject = State()
    waiting_for_time = State()


class RepeatLessonStates(StatesGroup):
    waiting_for_subject = State()
    waiting_for_time = State()


class RescheduleStates(StatesGroup):
    choosing_lesson = State()
    waiting_for_new_time = State()


class CancelLessonStates(StatesGroup):
    choosing_lesson = State()


class MyScheduleStates(StatesGroup):
    viewing_schedule = State()


class InteractiveScheduleStates(StatesGroup):
    choosing_day = State()
    waiting_for_start_time = State()


class TutorRescheduleStates(StatesGroup):
    choosing_lesson = State()
    waiting_for_new_time = State()


class BroadcastMessageStates(StatesGroup):
    waiting_for_message = State()


# ============================================================================
# ДЕКОРАТОР И БАЗОВЫЕ ХЕЛПЕРЫ
# ============================================================================

def safe_handler(func):
    @functools.wraps(func)
    async def wrapper(callback: types.CallbackQuery, *args, **kwargs):
        try:
            return await func(callback, *args, **kwargs)
        except Exception as e:
            print(f"❌ Ошибка в {func.__name__}: {e}")
            traceback.print_exc()
            try:
                await callback.answer(
                    "⚠️ Произошла ошибка. Попробуйте позже.", show_alert=True
                )
            except Exception:
                pass

    return wrapper


def esc(value) -> str:
    return html.escape(str(value if value is not None else ""))


def create_request_id() -> str:
    return str(uuid.uuid4())[:8]


def parse_time(time_str: str) -> Tuple[int, int]:
    parts = str(time_str).strip().split(":")
    return int(parts[0]), int(parts[1])


def parse_lesson_datetime(dt_str: str) -> Optional[datetime]:
    if not dt_str:
        return None
    try:
        dt = datetime.fromisoformat(dt_str)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=MSK_TIMEZONE)
        else:
            dt = dt.astimezone(MSK_TIMEZONE)
        return dt
    except Exception:
        return None


def is_slot_in_past(lesson_dt: datetime) -> bool:
    return lesson_dt <= datetime.now(tz=MSK_TIMEZONE)


# ============================================================================
# НЕДЕЛИ И РАСПИСАНИЕ
# ============================================================================

def get_week_start(week_offset: int = 0) -> datetime:
    now = datetime.now(tz=MSK_TIMEZONE)
    monday = (now - timedelta(days=now.weekday())).replace(
        hour=0, minute=0, second=0, microsecond=0
    )
    return monday + timedelta(weeks=week_offset)


def get_week_key(week_offset: int = 0) -> str:
    return get_week_start(week_offset).strftime("%Y-%m-%d")


def get_week_bounds(week_offset: int = 0) -> Tuple[datetime, datetime]:
    start = get_week_start(week_offset)
    return start, start + timedelta(days=7)


def get_week_label(week_offset: int = 0) -> str:
    return "Текущая неделя" if week_offset == 0 else "Следующая неделя"


def get_week_period_str(week_offset: int = 0) -> str:
    start = get_week_start(week_offset)
    end = start + timedelta(days=6)
    return f"{start.strftime('%d.%m')} – {end.strftime('%d.%m')}"


def get_lesson_week_offset(lesson_dt: datetime) -> int:
    next_start, next_end = get_week_bounds(1)
    if next_start <= lesson_dt < next_end:
        return 1
    return 0


def get_week_dates(week_offset: int = 0) -> Dict[str, Tuple[datetime, str]]:
    week_start = get_week_start(week_offset)
    week: Dict[str, Tuple[datetime, str]] = {}
    for offset, day_name in enumerate(DAYS_ORDER):
        date = week_start + timedelta(days=offset)
        date_str = f"{date.day} {MONTHS_RU[date.month]}"
        week[day_name] = (date, date_str)
    return week


def get_week_schedule(week_offset: int = 0) -> Dict:
    all_schedules = load_data("schedule")
    week_key = get_week_key(week_offset)

    if week_key in all_schedules and isinstance(all_schedules[week_key], dict):
        saved = all_schedules[week_key]
        return {day: saved.get(day, []) for day in DAYS_ORDER}

    # Если расписание ещё вообще ни разу не сохранялось — для текущей недели берём DEFAULT_SCHEDULE
    if week_offset == 0 and not all_schedules:
        return {day: list(DEFAULT_SCHEDULE.get(day, [])) for day in DAYS_ORDER}

    # Ненастроенная следующая неделя всегда открывается пустой
    return {day: [] for day in DAYS_ORDER}


def prune_old_schedules(all_schedules: Dict, keep_weeks_back: int = 3) -> Dict:
    cutoff = (get_week_start(0) - timedelta(weeks=keep_weeks_back)).strftime("%Y-%m-%d")
    return {
        k: v
        for k, v in all_schedules.items()
        if isinstance(v, dict) and k >= cutoff
    }


def get_lesson_datetime(
    day_name: str, time_str: str, week_offset: int = 0
) -> Optional[datetime]:
    week = get_week_dates(week_offset)
    if day_name not in week:
        return None
    date_obj, _ = week[day_name]
    hour, minute = parse_time(time_str)
    return date_obj.replace(
        hour=hour, minute=minute, second=0, microsecond=0, tzinfo=MSK_TIMEZONE
    )


# ============================================================================
# ПРОВЕРКА ЗАНЯТОСТИ И СВОБОДНЫХ СЛОТОВ
# ============================================================================

def get_booked_times(exclude_lesson_id: Optional[str] = None) -> Dict[str, bool]:
    booked: Dict[str, bool] = {}
    confirmed = load_data("confirmed_lessons")

    for lesson_id, lesson in confirmed.items():
        if exclude_lesson_id and lesson_id == exclude_lesson_id:
            continue
        lesson_dt = parse_lesson_datetime(lesson.get("lesson_datetime", ""))
        if not lesson_dt:
            continue
        key = lesson_dt.strftime("%Y-%m-%d_%H:%M")
        booked[key] = True

    return booked


def is_datetime_booked(
    lesson_dt: datetime, exclude_lesson_id: Optional[str] = None
) -> bool:
    key = lesson_dt.astimezone(MSK_TIMEZONE).strftime("%Y-%m-%d_%H:%M")
    return key in get_booked_times(exclude_lesson_id=exclude_lesson_id)


def is_time_slot_booked(
    day_name: str,
    time_str: str,
    week_offset: int = 0,
    exclude_lesson_id: Optional[str] = None,
) -> bool:
    lesson_dt = get_lesson_datetime(day_name, time_str, week_offset)
    if not lesson_dt:
        return True
    return is_datetime_booked(lesson_dt, exclude_lesson_id=exclude_lesson_id)


def get_available_times(
    day_name: str, schedule: Dict, week_offset: int = 0
) -> List[str]:
    all_times = schedule.get(day_name, [])
    if isinstance(all_times, str) and all_times.strip().lower() == "нет":
        return []
    if not all_times or not isinstance(all_times, list):
        return []

    booked = get_booked_times()
    available: List[str] = []

    for time_val in all_times:
        try:
            time_str = str(time_val).strip()
            if not time_str:
                continue
            lesson_dt = get_lesson_datetime(day_name, time_str, week_offset)
            if not lesson_dt:
                continue
            if is_slot_in_past(lesson_dt):
                continue
            key = lesson_dt.strftime("%Y-%m-%d_%H:%M")
            if key not in booked:
                available.append(time_str)
        except Exception as e:
            print(f"⚠️ Ошибка проверки слота {time_val}: {e}")

    return available


# ============================================================================
# ПОИСК КОНФЛИКТОВ ПРИ СОХРАНЕНИИ РАСПИСАНИЯ
# ============================================================================

def find_conflicting_lessons(
    week_offset: int, week_schedule: Dict
) -> Tuple[List[Tuple[str, Dict, datetime, str]], int, bool]:
    """
    Возвращает:
    - список новых конфликтов [(lesson_id, lesson, lesson_dt, conflict_sig), ...]
    - число уже уведомлённых ранее конфликтов
    - bool: нужно ли сохранить обновлённые флаги в confirmed_lessons
    """
    confirmed = load_data("confirmed_lessons")
    start_of_week, end_of_week = get_week_bounds(week_offset)
    week_key = get_week_key(week_offset)

    to_notify: List[Tuple[str, Dict, datetime, str]] = []
    already_notified = 0
    modified = False

    for lesson_id, lesson in confirmed.items():
        lesson_dt = parse_lesson_datetime(lesson.get("lesson_datetime", ""))
        if not lesson_dt:
            continue
        if not (start_of_week <= lesson_dt < end_of_week):
            continue
        if is_slot_in_past(lesson_dt):
            continue

        day_name = DAYS_ORDER[lesson_dt.weekday()]
        time_str = lesson_dt.strftime("%H:%M")
        day_slots = week_schedule.get(day_name, [])

        if isinstance(day_slots, list):
            normalized_slots = {str(s).strip() for s in day_slots if str(s).strip()}
        else:
            normalized_slots = set()

        if time_str in normalized_slots:
            if "conflict_notified_for" in lesson:
                del confirmed[lesson_id]["conflict_notified_for"]
                modified = True
            continue

        conflict_sig = f"{week_key}:{lesson_dt.isoformat()}"
        if lesson.get("conflict_notified_for") == conflict_sig:
            already_notified += 1
        else:
            to_notify.append((lesson_id, lesson, lesson_dt, conflict_sig))

    if modified:
        # Сохранение выполнит вызывающая функция вместе с новыми отметками
        pass

    return to_notify, already_notified, modified


# ============================================================================
# РАБОТА С УЧЕНИКАМИ И ЗАНЯТИЯМИ
# ============================================================================

async def cache_student_info(student_id: int, name: str, grade: str) -> None:
    STUDENT_CACHE[student_id] = {"name": name, "grade": grade}
    students = load_data("students")
    students[str(student_id)] = {"name": name, "grade": grade}
    await save_data("students", students)


def get_student_info(student_id: int) -> Optional[Dict]:
    if student_id in STUDENT_CACHE and STUDENT_CACHE[student_id].get("name"):
        return STUDENT_CACHE[student_id]

    students = load_data("students")
    if str(student_id) in students:
        info = students[str(student_id)]
        STUDENT_CACHE[student_id] = info
        return info

    for source_key in ("confirmed_lessons", "pending_requests"):
        source = load_data(source_key)
        for item in source.values():
            if item.get("student_id") == student_id:
                name = item.get("student_name", "")
                grade = item.get("student_class", "")
                if name and grade:
                    info = {"name": name, "grade": grade}
                    STUDENT_CACHE[student_id] = info
                    return info

    return None


def get_all_students() -> Dict[int, Dict]:
    all_students: Dict[int, Dict] = {}

    students_data = load_data("students")
    for sid_str, info in students_data.items():
        try:
            sid = int(sid_str)
            if sid != TUTOR_ID and sid not in all_students:
                all_students[sid] = {
                    "name": info.get("name", "Ученик"),
                    "class": info.get("grade", ""),
                }
        except Exception:
            pass

    for source_key in ("confirmed_lessons", "pending_requests"):
        source = load_data(source_key)
        for item in source.values():
            sid = item.get("student_id")
            if sid and sid != TUTOR_ID and sid not in all_students:
                all_students[sid] = {
                    "name": item.get("student_name", "Ученик"),
                    "class": item.get("student_class", ""),
                }

    for sid, info in STUDENT_CACHE.items():
        if sid != TUTOR_ID and sid not in all_students:
            all_students[sid] = {
                "name": info.get("name", "Ученик"),
                "class": info.get("grade", ""),
            }

    return all_students


def _prepare_lesson_copy(lesson: Dict, lesson_dt: datetime) -> Dict:
    item = dict(lesson)
    item["date_str"] = lesson_dt.strftime("%d.%m.%Y")
    item["time"] = lesson_dt.strftime("%H:%M")
    return item


def get_student_lessons(
    student_id: int,
    week_offset: Optional[int] = None,
    only_upcoming: bool = False,
) -> Dict[str, Dict]:
    confirmed = load_data("confirmed_lessons")
    start_bound = end_bound = None
    if week_offset is not None:
        start_bound, end_bound = get_week_bounds(week_offset)

    result: Dict[str, Dict] = {}
    for lid, lesson in confirmed.items():
        if lesson.get("student_id") != student_id:
            continue
        lesson_dt = parse_lesson_datetime(lesson.get("lesson_datetime", ""))
        if not lesson_dt:
            continue
        if only_upcoming and is_slot_in_past(lesson_dt):
            continue
        if start_bound is not None and not (start_bound <= lesson_dt < end_bound):
            continue
        result[lid] = _prepare_lesson_copy(lesson, lesson_dt)

    return dict(
        sorted(result.items(), key=lambda pair: pair[1].get("lesson_datetime", ""))
    )


def get_tutor_lessons(
    week_offset: Optional[int] = None,
    only_upcoming: bool = False,
) -> Dict[str, Dict]:
    confirmed = load_data("confirmed_lessons")
    start_bound = end_bound = None
    if week_offset is not None:
        start_bound, end_bound = get_week_bounds(week_offset)

    result: Dict[str, Dict] = {}
    for lid, lesson in confirmed.items():
        lesson_dt = parse_lesson_datetime(lesson.get("lesson_datetime", ""))
        if not lesson_dt:
            continue
        if only_upcoming and is_slot_in_past(lesson_dt):
            continue
        if start_bound is not None and not (start_bound <= lesson_dt < end_bound):
            continue
        result[lid] = _prepare_lesson_copy(lesson, lesson_dt)

    return dict(
        sorted(result.items(), key=lambda pair: pair[1].get("lesson_datetime", ""))
    )


# ============================================================================
# ФОРМАТИРОВАНИЕ И ПАРСИНГ ВРЕМЕНИ
# ============================================================================

def format_student_schedule_message(lessons: Dict, week_offset: int = 0) -> str:
    label = get_week_label(week_offset)
    period = get_week_period_str(week_offset)
    header = f"📚 <b>Ваше расписание — {label} ({period})</b>\n\n"

    if not lessons:
        return header + "📭 На эту неделю занятий нет."

    text = header
    for lesson in sorted(lessons.values(), key=lambda x: x.get("lesson_datetime", "")):
        dt = parse_lesson_datetime(lesson.get("lesson_datetime", ""))
        if not dt:
            continue
        day_ru = DAYS_RU.get(DAYS_ORDER[dt.weekday()], "")
        status_line = (
            "✅ Подтверждено (вы подтвердили присутствие)"
            if lesson.get("student_confirmed")
            else "✅ Подтверждено"
        )
        text += (
            f"📅 {day_ru}, {dt.strftime('%d.%m.%Y')} в {dt.strftime('%H:%M')}\n"
            f" Предмет: {esc(lesson.get('subject', 'Неизвестный предмет'))}\n"
            f" Статус: {status_line}\n\n"
        )
    return text


def format_tutor_schedule_message(lessons: Dict, week_offset: int = 0) -> str:
    label = get_week_label(week_offset)
    period = get_week_period_str(week_offset)
    header = f"📚 <b>Ваше расписание — {label} ({period})</b>\n\n"

    if not lessons:
        return header + "📭 На эту неделю занятий нет."

    text = header
    for lesson in sorted(lessons.values(), key=lambda x: x.get("lesson_datetime", "")):
        dt = parse_lesson_datetime(lesson.get("lesson_datetime", ""))
        if not dt:
            continue
        day_ru = DAYS_RU.get(DAYS_ORDER[dt.weekday()], "")
        confirmed_mark = " (ученик подтвердил 👍)" if lesson.get("student_confirmed") else ""
        text += (
            f"📅 {day_ru}, {dt.strftime('%d.%m.%Y')} в {dt.strftime('%H:%M')}\n"
            f" Ученик: {esc(lesson.get('student_name', 'Неизвестный ученик'))}\n"
            f" Предмет: {esc(lesson.get('subject', 'Неизвестный предмет'))}\n"
            f" Статус: ✅ Подтверждено{confirmed_mark}\n\n"
        )
    return text


def parse_time_input(text: str):
    cleaned = text.strip()
    if cleaned.lower() in ("нет", "no", "-", "skip"):
        return None
    try:
        if ":" in cleaned:
            parts = cleaned.split(":")
            h = int(parts[0])
            m = int(parts[1]) if len(parts) > 1 else 0
        else:
            h = int(cleaned)
            m = 0
        if 0 <= h < 24 and 0 <= m < 60:
            return (h, m)
    except Exception:
        pass
    return "invalid"


def generate_time_slots(start_hour: int, start_minute: int) -> List[str]:
    slots: List[str] = []
    current_hour = start_hour
    current_minute = start_minute
    max_minutes = MAX_WORK_HOUR * 60 + MAX_WORK_MINUTE

    while True:
        current_minutes = current_hour * 60 + current_minute
        if current_minutes > max_minutes or current_hour >= 24:
            break
        slots.append(f"{current_hour:02d}:{current_minute:02d}")
        current_minute += SLOT_DURATION
        if current_minute >= 60:
            current_hour += current_minute // 60
            current_minute %= 60

    return slots


def format_schedule_for_preview(schedule_dict: Dict, week_offset: int = 0) -> str:
    label = get_week_label(week_offset)
    period = get_week_period_str(week_offset)
    message = f"📋 <b>Расписание — {label} ({period})</b>\n\n"

    for day_name in DAYS_ORDER:
        day_ru = DAYS_RU[day_name]
        times = schedule_dict.get(day_name, [])
        if isinstance(times, str) and times.strip().lower() == "нет":
            times_str = "❌ нет занятий"
        elif isinstance(times, list) and times:
            times_str = ", ".join(times)
        else:
            times_str = "⏳ не установлено"
        message += f"📅 {day_ru}: {times_str}\n"

    return message
