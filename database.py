import sqlite3
from datetime import datetime, timezone

DB_FILE = "silentai.db"


def _utc_now():
    return datetime.now(timezone.utc).isoformat()


def init_db():
    conn = sqlite3.connect(DB_FILE)
    cursor = conn.cursor()
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS settings (
        phone_number TEXT PRIMARY KEY,
        mode TEXT DEFAULT 'silent',
        language TEXT DEFAULT 'en-IN',
        max_duration_seconds INTEGER DEFAULT 3600,
        updated_at TEXT
    )
    """)
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS call_logs (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        call_sid TEXT UNIQUE,
        caller_number TEXT,
        mode_used TEXT,
        duration_seconds INTEGER,
        status TEXT,
        created_at TEXT
    )
    """)
    conn.commit()
    conn.close()


def get_caller_settings(phone_number: str) -> dict:
    conn = sqlite3.connect(DB_FILE)
    cursor = conn.cursor()
    cursor.execute(
        "SELECT mode, language, max_duration_seconds FROM settings WHERE phone_number = ?",
        (phone_number,),
    )
    row = cursor.fetchone()
    if not row and phone_number != "default":
        cursor.execute(
            "SELECT mode, language, max_duration_seconds FROM settings WHERE phone_number = 'default'"
        )
        row = cursor.fetchone()
    conn.close()
    if row:
        return {
            "mode": row[0] or "silent",
            "language": row[1] or "en-IN",
            "max_duration_seconds": row[2] or 3600,
        }
    return {"mode": "silent", "language": "en-IN", "max_duration_seconds": 3600}


def get_caller_mode(caller_number: str) -> str:
    return get_caller_settings(caller_number)["mode"]


def set_caller_mode(caller_number: str, mode: str, language: str = "en-IN"):
    conn = sqlite3.connect(DB_FILE)
    cursor = conn.cursor()
    cursor.execute(
        """
        INSERT INTO settings (phone_number, mode, language, updated_at)
        VALUES (?, ?, ?, ?)
        ON CONFLICT(phone_number) DO UPDATE SET
            mode = excluded.mode,
            language = excluded.language,
            updated_at = excluded.updated_at
        """,
        (caller_number, mode, language, _utc_now()),
    )
    conn.commit()
    conn.close()


def log_call_start(call_sid: str, caller: str, mode: str):
    conn = sqlite3.connect(DB_FILE)
    cursor = conn.cursor()
    cursor.execute(
        """
        INSERT OR REPLACE INTO call_logs (call_sid, caller_number, mode_used, duration_seconds, status, created_at)
        VALUES (?, ?, ?, 0, 'in-progress', ?)
        """,
        (call_sid, caller, mode, _utc_now()),
    )
    conn.commit()
    conn.close()


def log_call_end(call_sid: str, duration: int):
    conn = sqlite3.connect(DB_FILE)
    cursor = conn.cursor()
    cursor.execute(
        "UPDATE call_logs SET duration_seconds = ?, status = 'completed' WHERE call_sid = ?",
        (duration, call_sid),
    )
    conn.commit()
    conn.close()


def fetch_logs(limit: int = 50):
    conn = sqlite3.connect(DB_FILE)
    cursor = conn.cursor()
    cursor.execute(
        "SELECT call_sid, caller_number, mode_used, duration_seconds, status, created_at FROM call_logs ORDER BY id DESC LIMIT ?",
        (limit,),
    )
    rows = cursor.fetchall()
    conn.close()
    return [
        {
            "call_sid": r[0],
            "caller": r[1],
            "mode": r[2],
            "duration": r[3],
            "status": r[4],
            "created_at": str(r[5]),
        }
        for r in rows
    ]
