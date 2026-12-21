# -*- coding: utf-8 -*-

import asyncio
import copy
import json
import os
import ssl
import traceback
from datetime import datetime, timedelta
from pathlib import Path
from typing import Dict, Optional, Set

try:
    import asyncpg
except ImportError:
    asyncpg = None

from config import (
    COLLECTION_KEYS,
    DATA_DIR,
    DATABASE_URL,
    DAYS_ORDER,
    MSK_TIMEZONE,
    TUTOR_ID,
)

STUDENT_CACHE: Dict[int, Dict[str, str]] = {}

_STORE: Dict[str, Dict] = {key: {} for key in COLLECTION_KEYS}
_dirty_keys: Set[str] = set()
_pool = None
_use_pg = False
_pg_lock = asyncio.Lock()


def _filepath(key: str) -> Path:
    return DATA_DIR / f"{key}.json"


def _current_monday_key() -> str:
    now = datetime.now(tz=MSK_TIMEZONE)
    monday = (now - timedelta(days=now.weekday())).replace(
        hour=0, minute=0, second=0, microsecond=0
    )
    return monday.strftime("%Y-%m-%d")


def _build_ssl_context() -> ssl.SSLContext:
    ctx = ssl.create_default_context()
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    return ctx


def _read_local_json(key: str) -> Dict:
    path = _filepath(key)
    try:
        if path.exists():
            with open(path, "r", encoding="utf-8") as f:
                data = json.load(f)
                if isinstance(data, dict):
                    return data
    except Exception as e:
        print(f"⚠️ Ошибка при чтении {path.name}: {e}")
    return {}


def _write_local_json_atomic(key: str, data: Dict) -> None:
    path = _filepath(key)
    tmp_path = path.with_suffix(".json.tmp")
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
        os.replace(tmp_path, path)
    except Exception as e:
        print(f"⚠️ Ошибка атомарной записи {path.name}: {e}")
        try:
            if tmp_path.exists():
                tmp_path.unlink()
        except Exception:
            pass


async def _upsert_pg(key: str, data: Dict) -> bool:
    if not _use_pg or _pool is None:
        return False
    try:
        payload = json.dumps(data, ensure_ascii=False)
        async with _pool.acquire() as conn:
            await conn.execute(
                """
                INSERT INTO bot_storage (key, data, updated_at)
                VALUES ($1, $2::jsonb, NOW())
                ON CONFLICT (key) DO UPDATE
                SET data = EXCLUDED.data, updated_at = NOW()
                """,
                key,
                payload,
            )
        return True
    except Exception as e:
        print(f"⚠️ Ошибка записи '{key}' в Supabase: {e}")
        return False


async def _migrate_legacy_schedule() -> None:
    raw_sched = _STORE.get("schedule", {})
    if not raw_sched or not isinstance(raw_sched, dict):
        return

    if any(k in DAYS_ORDER for k in raw_sched.keys()):
        week_key = _current_monday_key()
        normalized_week = {day: raw_sched.get(day, []) for day in DAYS_ORDER}
        migrated = {week_key: normalized_week}
        print(f"🔄 Миграция старого формата расписания на неделю {week_key}")
        await save_data("schedule", migrated)


async def init_storage() -> None:
    global _pool, _use_pg

    for key in COLLECTION_KEYS:
        _STORE[key] = _read_local_json(key)

    if DATABASE_URL and asyncpg is not None:
        ssl_ctx = _build_ssl_context()
        last_error: Optional[Exception] = None

        for attempt in range(1, 4):
            try:
                _pool = await asyncpg.create_pool(
                    dsn=DATABASE_URL,
                    min_size=1,
                    max_size=3,
                    command_timeout=15,
                    statement_cache_size=0,
                    ssl=ssl_ctx,
                )
                async with _pool.acquire() as conn:
                    await conn.execute(
                        """
                        CREATE TABLE IF NOT EXISTS bot_storage (
                            key TEXT PRIMARY KEY,
                            data JSONB NOT NULL DEFAULT '{}'::jsonb,
                            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                        )
                        """
                    )
                    rows = await conn.fetch("SELECT key, data FROM bot_storage")

                _use_pg = True
                db_keys = set()

                for row in rows:
                    key = row["key"]
                    raw_val = row["data"]
                    if isinstance(raw_val, str):
                        parsed = json.loads(raw_val)
                    elif isinstance(raw_val, dict):
                        parsed = raw_val
                    else:
                        parsed = {}

                    if key in COLLECTION_KEYS and isinstance(parsed, dict):
                        _STORE[key] = parsed
                        _write_local_json_atomic(key, parsed)
                        db_keys.add(key)

                # Если база пустая, а локальные файлы непустые — переносим в Supabase
                for key in COLLECTION_KEYS:
                    if key not in db_keys:
                        await _upsert_pg(key, _STORE[key])

                print("✅ Подключено к Supabase PostgreSQL (таблица bot_storage готова)")
                break
            except Exception as e:
                last_error = e
                print(f"⚠️ Попытка {attempt}/3 подключения к Supabase не удалась: {e}")
                if _pool is not None:
                    try:
                        await _pool.close()
                    except Exception:
                        pass
                    _pool = None
                if attempt < 3:
                    await asyncio.sleep(2 * attempt)

        if not _use_pg:
            print(f"❌ НЕ УДАЛОСЬ ПОДКЛЮЧИТЬСЯ К SUPABASE: {last_error}")
            print("⚠️ Бот запущен в резервном режиме на локальных JSON-файлах (bot_data/)")
    elif DATABASE_URL and asyncpg is None:
        print("⚠️ Задан DATABASE_URL, но пакет asyncpg не установлен. Работаю на JSON.")
    else:
        print("ℹ️ DATABASE_URL не задан. Работаю на локальных JSON-файлах (bot_data/).")

    await _migrate_legacy_schedule()
    restore_cache_from_files()


def is_postgres_active() -> bool:
    return _use_pg


def load_data(key: str) -> Dict:
    data = _STORE.get(key, {})
    return copy.deepcopy(data) if isinstance(data, dict) else {}


async def save_data(key: str, data: Dict) -> bool:
    if not isinstance(data, dict):
        print(f"⚠️ Попытка сохранить некорректные данные в '{key}'")
        return False

    snapshot = copy.deepcopy(data)
    _STORE[key] = snapshot
    _write_local_json_atomic(key, snapshot)

    if _use_pg:
        async with _pg_lock:
            ok = await _upsert_pg(key, snapshot)
        if ok:
            _dirty_keys.discard(key)
        else:
            _dirty_keys.add(key)
        return ok

    return True


async def sync_dirty_keys() -> None:
    if not _use_pg or not _dirty_keys:
        return
    for key in list(_dirty_keys):
        snapshot = copy.deepcopy(_STORE.get(key, {}))
        async with _pg_lock:
            ok = await _upsert_pg(key, snapshot)
        if ok:
            _dirty_keys.discard(key)
            print(f"✅ Несохранённые данные '{key}' дозаписаны в Supabase")


async def touch_db() -> None:
    if not _use_pg or _pool is None:
        return
    try:
        async with _pool.acquire() as conn:
            await conn.fetchval("SELECT key FROM bot_storage LIMIT 1")
    except Exception as e:
        print(f"⚠️ Ошибка проверки связи с Supabase: {e}")


async def close_storage() -> None:
    global _pool, _use_pg
    if _dirty_keys and _use_pg:
        await sync_dirty_keys()
    if _pool is not None:
        try:
            await _pool.close()
            print("✅ Соединение с Supabase закрыто")
        except Exception as e:
            print(f"⚠️ Ошибка при закрытии пула Supabase: {e}")
        _pool = None
        _use_pg = False


def restore_cache_from_files() -> None:
    STUDENT_CACHE.clear()

    students_data = load_data("students")
    for student_id_str, info in students_data.items():
        try:
            sid = int(student_id_str)
            if sid != TUTOR_ID and isinstance(info, dict):
                STUDENT_CACHE[sid] = {
                    "name": info.get("name", ""),
                    "grade": info.get("grade", ""),
                }
        except Exception:
            pass

    for source_key in ("confirmed_lessons", "pending_requests"):
        source = load_data(source_key)
        for item in source.values():
            if not isinstance(item, dict):
                continue
            sid = item.get("student_id")
            if sid and sid != TUTOR_ID and sid not in STUDENT_CACHE:
                name = item.get("student_name", "")
                grade = item.get("student_class", "")
                if name and grade:
                    STUDENT_CACHE[sid] = {"name": name, "grade": grade}

    print(f"✅ STUDENT_CACHE восстановлен: {len(STUDENT_CACHE)} записей")


async def cleanup_stale_requests() -> None:
    now = datetime.now(tz=MSK_TIMEZONE)
    pending_keys = (
        "pending_requests",
        "pending_reschedules",
        "pending_cancels",
        "pending_tutor_reschedules",
    )

    for key in pending_keys:
        data = load_data(key)
        stale_ids = []

        for req_id, req in data.items():
            try:
                req_time = datetime.fromisoformat(req.get("timestamp", ""))
                if req_time.tzinfo is None:
                    req_time = req_time.replace(tzinfo=MSK_TIMEZONE)
                if (now - req_time).total_seconds() > 86400:
                    stale_ids.append(req_id)
            except Exception:
                pass

        for req_id in stale_ids:
            del data[req_id]
            print(f"🗑️ Удалён устаревший запрос ({key}): {req_id}")

        if stale_ids:
            try:
                await save_data(key, data)
            except Exception as e:
                print(f"⚠️ Не удалось сохранить '{key}' после очистки: {e}")
                traceback.print_exc()
