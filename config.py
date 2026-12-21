# -*- coding: utf-8 -*-

import os
from datetime import timedelta, timezone
from pathlib import Path
from dotenv import load_dotenv

load_dotenv()

PORT = int(os.getenv("PORT", "10000"))
TOKEN = os.getenv("TOKEN", "").strip()

if not TOKEN:
    raise RuntimeError("Не задана переменная окружения TOKEN в настройках Render!")

TUTOR_ID = int(os.getenv("TUTOR_ID", "1339816111").strip())
LESSON_LINK = os.getenv("LESSON_LINK", "").strip()
DATABASE_URL = (
    os.getenv("DATABASE_URL", "")
    .strip()
    .replace("\r", "")
    .replace("\n", "")
)
RENDER_URL = (
    os.getenv("RENDER_URL") or os.getenv("RENDER_EXTERNAL_URL") or ""
).strip().rstrip("/")

SUBJECTS = ["Математика", "Физика", "Химия"]

SLOT_DURATION = 60
MAX_WORK_HOUR = 21
MAX_WORK_MINUTE = 0

MSK_TIMEZONE = timezone(timedelta(hours=3))

DAYS_RU = {
    "Monday": "Понедельник",
    "Tuesday": "Вторник",
    "Wednesday": "Среда",
    "Thursday": "Четверг",
    "Friday": "Пятница",
    "Saturday": "Суббота",
    "Sunday": "Воскресенье",
}

DAYS_ORDER = list(DAYS_RU.keys())

MONTHS_RU = {
    1: "января",
    2: "февраля",
    3: "марта",
    4: "апреля",
    5: "мая",
    6: "июня",
    7: "июля",
    8: "августа",
    9: "сентября",
    10: "октября",
    11: "ноября",
    12: "декабря",
}

DEFAULT_SCHEDULE = {
    "Monday": [f"{h}:00" for h in range(18, 21)],
    "Tuesday": [f"{h}:30" for h in range(19, 21)],
    "Wednesday": [],
    "Thursday": ["18:15", "19:15", "20:15"],
    "Friday": [],
    "Saturday": [f"{h}:30" for h in range(16, 21)],
    "Sunday": [],
}

if os.path.exists("/app"):
    DATA_DIR = Path("/app/bot_data")
else:
    DATA_DIR = Path.cwd() / "bot_data"

DATA_DIR.mkdir(parents=True, exist_ok=True)

COLLECTION_KEYS = (
    "students",
    "schedule",
    "pending_requests",
    "confirmed_lessons",
    "pending_reschedules",
    "pending_cancels",
    "pending_tutor_reschedules",
    "message_log",
    "meta",
)
