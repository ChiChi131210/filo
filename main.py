import hashlib
import json
import os
import secrets
import sqlite3
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional

try:
    import libsql
except ImportError:
    libsql = None

from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

BASE_DIR = Path(__file__).resolve().parent
STATIC_DIR = BASE_DIR / "static"
STATIC_DIR.mkdir(parents=True, exist_ok=True)

DATA_DIR = Path("/data") if Path("/data").exists() else BASE_DIR
DATA_DIR.mkdir(parents=True, exist_ok=True)
DB_PATH = DATA_DIR / "filo.db"

_TURSO_URL = os.environ.get("TURSO_DATABASE_URL", "").strip()
_TURSO_TOKEN = os.environ.get("TURSO_AUTH_TOKEN", "").strip()
_TURSO_SYNCED = False

SESSION_TTL_DAYS = 90
ONLINE_WINDOW_SECONDS = 45
CALL_TTL_SECONDS = 120
STATUS_TTL_HOURS = 24
ALLOWED_REACTIONS = ("👍", "❤️", "😂", "🔥")

app = FastAPI(title="Filo")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

TYPING_STATE: dict[tuple[int, int], float] = {}
CALLS_BY_ID: dict[str, dict] = {}
USER_SIGNAL_QUEUE: dict[int, list[dict]] = {}


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def now_iso() -> str:
    return now_utc().isoformat()


def future_iso(days: int = SESSION_TTL_DAYS) -> str:
    return (now_utc() + timedelta(days=days)).isoformat()


def _ensure_turso_sync(conn) -> None:
    global _TURSO_SYNCED
    if not _TURSO_URL or _TURSO_SYNCED:
        return
    if hasattr(conn, "sync"):
        conn.sync()
    _TURSO_SYNCED = True


def get_conn():
    if _TURSO_URL and libsql is not None:
        conn = libsql.connect(
            str(DB_PATH),
            sync_url=_TURSO_URL,
            auth_token=_TURSO_TOKEN or None,
        )
        _ensure_turso_sync(conn)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        return conn
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    return conn


def init_db() -> None:
    with get_conn() as conn:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS users (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                username TEXT NOT NULL UNIQUE COLLATE NOCASE,
                display_name TEXT NOT NULL DEFAULT '',
                password_hash TEXT NOT NULL,
                avatar TEXT NOT NULL DEFAULT '🙂',
                avatar_photo TEXT NOT NULL DEFAULT '',
                bio TEXT NOT NULL DEFAULT 'Disponibile su Filo',
                theme TEXT NOT NULL DEFAULT 'light',
                enter_to_send INTEGER NOT NULL DEFAULT 1,
                last_seen_at TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS sessions (
                token TEXT PRIMARY KEY,
                user_id INTEGER NOT NULL,
                created_at TEXT NOT NULL,
                expires_at TEXT NOT NULL DEFAULT '',
                FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE
            );

            CREATE TABLE IF NOT EXISTS contacts (
                user_id INTEGER NOT NULL,
                contact_id INTEGER NOT NULL,
                created_at TEXT NOT NULL,
                PRIMARY KEY (user_id, contact_id),
                FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE,
                FOREIGN KEY (contact_id) REFERENCES users(id) ON DELETE CASCADE
            );

            CREATE TABLE IF NOT EXISTS messages (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                sender_id INTEGER NOT NULL,
                recipient_id INTEGER NOT NULL,
                content TEXT NOT NULL DEFAULT '',
                msg_type TEXT NOT NULL DEFAULT 'text',
                audio_data TEXT NOT NULL DEFAULT '',
                audio_duration INTEGER NOT NULL DEFAULT 0,
                media_data TEXT NOT NULL DEFAULT '',
                media_mime TEXT NOT NULL DEFAULT '',
                reply_to_id INTEGER DEFAULT NULL,
                deleted INTEGER NOT NULL DEFAULT 0,
                edited_at TEXT DEFAULT NULL,
                reactions_json TEXT NOT NULL DEFAULT '{}',
                read_at TEXT DEFAULT NULL,
                created_at TEXT NOT NULL,
                FOREIGN KEY (sender_id) REFERENCES users(id) ON DELETE CASCADE,
                FOREIGN KEY (recipient_id) REFERENCES users(id) ON DELETE CASCADE
            );

            CREATE TABLE IF NOT EXISTS statuses (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER NOT NULL,
                status_type TEXT NOT NULL DEFAULT 'text',
                content TEXT NOT NULL DEFAULT '',
                media_data TEXT NOT NULL DEFAULT '',
                bg_color TEXT NOT NULL DEFAULT '#5b5ce6',
                created_at TEXT NOT NULL,
                expires_at TEXT NOT NULL,
                FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE
            );

            CREATE TABLE IF NOT EXISTS status_views (
                status_id INTEGER NOT NULL,
                viewer_id INTEGER NOT NULL,
                viewed_at TEXT NOT NULL,
                PRIMARY KEY (status_id, viewer_id),
                FOREIGN KEY (status_id) REFERENCES statuses(id) ON DELETE CASCADE,
                FOREIGN KEY (viewer_id) REFERENCES users(id) ON DELETE CASCADE
            );

            CREATE TABLE IF NOT EXISTS call_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                call_id TEXT NOT NULL DEFAULT '',
                caller_id INTEGER NOT NULL,
                callee_id INTEGER NOT NULL,
                with_video INTEGER NOT NULL DEFAULT 0,
                status TEXT NOT NULL DEFAULT 'missed',
                duration_sec INTEGER NOT NULL DEFAULT 0,
                created_at TEXT NOT NULL,
                FOREIGN KEY (caller_id) REFERENCES users(id) ON DELETE CASCADE,
                FOREIGN KEY (callee_id) REFERENCES users(id) ON DELETE CASCADE
            );
            """
        )

        u_cols = {row["name"] for row in conn.execute("PRAGMA table_info(users)").fetchall()}
        if "display_name" not in u_cols:
            conn.execute("ALTER TABLE users ADD COLUMN display_name TEXT NOT NULL DEFAULT ''")
        if "avatar_photo" not in u_cols:
            conn.execute("ALTER TABLE users ADD COLUMN avatar_photo TEXT NOT NULL DEFAULT ''")
        if "theme" not in u_cols:
            conn.execute("ALTER TABLE users ADD COLUMN theme TEXT NOT NULL DEFAULT 'light'")
        if "enter_to_send" not in u_cols:
            conn.execute("ALTER TABLE users ADD COLUMN enter_to_send INTEGER NOT NULL DEFAULT 1")
        if "last_seen_at" not in u_cols:
            conn.execute("ALTER TABLE users ADD COLUMN last_seen_at TEXT NOT NULL DEFAULT ''")
            conn.execute("UPDATE users SET last_seen_at = created_at WHERE last_seen_at = ''")

        s_cols = {row["name"] for row in conn.execute("PRAGMA table_info(sessions)").fetchall()}
        if "expires_at" not in s_cols:
            conn.execute("ALTER TABLE sessions ADD COLUMN expires_at TEXT NOT NULL DEFAULT ''")
            conn.execute("UPDATE sessions SET expires_at = ? WHERE expires_at = ''", (future_iso(),))

        m_cols = {row["name"] for row in conn.execute("PRAGMA table_info(messages)").fetchall()}
        if "msg_type" not in m_cols:
            conn.execute("ALTER TABLE messages ADD COLUMN msg_type TEXT NOT NULL DEFAULT 'text'")
        if "audio_data" not in m_cols:
            conn.execute("ALTER TABLE messages ADD COLUMN audio_data TEXT NOT NULL DEFAULT ''")
        if "audio_duration" not in m_cols:
            conn.execute("ALTER TABLE messages ADD COLUMN audio_duration INTEGER NOT NULL DEFAULT 0")
        if "media_data" not in m_cols:
            conn.execute("ALTER TABLE messages ADD COLUMN media_data TEXT NOT NULL DEFAULT ''")
        if "media_mime" not in m_cols:
            conn.execute("ALTER TABLE messages ADD COLUMN media_mime TEXT NOT NULL DEFAULT ''")
        if "reply_to_id" not in m_cols:
            conn.execute("ALTER TABLE messages ADD COLUMN reply_to_id INTEGER DEFAULT NULL")
        if "deleted" not in m_cols:
            conn.execute("ALTER TABLE messages ADD COLUMN deleted INTEGER NOT NULL DEFAULT 0")
        if "edited_at" not in m_cols:
            conn.execute("ALTER TABLE messages ADD COLUMN edited_at TEXT DEFAULT NULL")
        if "reactions_json" not in m_cols:
            conn.execute("ALTER TABLE messages ADD COLUMN reactions_json TEXT NOT NULL DEFAULT '{}'")
        if "read_at" not in m_cols:
            conn.execute("ALTER TABLE messages ADD COLUMN read_at TEXT DEFAULT NULL")


@app.on_event("startup")
def on_startup() -> None:
    init_db()


def hash_password(password: str, salt: Optional[str] = None) -> str:
    if salt is None:
        salt = secrets.token_hex(16)
    digest = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt.encode("utf-8"), 100_000).hex()
    return f"{salt}${digest}"


def verify_password(password: str, stored_hash: str) -> bool:
    try:
        salt, digest = stored_hash.split("$", 1)
    except ValueError:
        return False
    candidate = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt.encode("utf-8"), 100_000).hex()
    return secrets.compare_digest(candidate, digest)


def normalize_username(raw: str) -> str:
    cleaned = raw.strip().lstrip("@")
    if len(cleaned) < 2 or len(cleaned) > 30:
        raise HTTPException(status_code=400, detail="Lo username deve avere tra 2 e 30 caratteri")
    if any(ch.isspace() for ch in cleaned):
        raise HTTPException(status_code=400, detail="Lo username non può contenere spazi")
    return cleaned


def extract_token(authorization: Optional[str], x_token: Optional[str]) -> Optional[str]:
    if x_token and x_token.strip():
        return x_token.strip()
    if authorization:
        parts = authorization.strip().split(" ", 1)
        if len(parts) == 2 and parts[0].lower() == "bearer":
            return parts[1].strip()
        return authorization.strip()
    return None


def get_current_user(
    authorization: Optional[str] = Header(default=None),
    x_token: Optional[str] = Header(default=None),
) -> sqlite3.Row:
    token = extract_token(authorization, x_token)
    if not token:
        raise HTTPException(status_code=401, detail="Non autenticato")

    with get_conn() as conn:
        row = conn.execute(
            """
            SELECT u.id, u.username, u.display_name, u.avatar, u.avatar_photo, u.bio,
                   u.theme, u.enter_to_send, u.last_seen_at, u.created_at, s.expires_at
            FROM sessions s
            JOIN users u ON u.id = s.user_id
            WHERE s.token = ?
            """,
            (token,),
        ).fetchone()

        if not row:
            raise HTTPException(status_code=401, detail="Sessione non valida")

        exp_str = row["expires_at"] or ""
        if exp_str:
            try:
                exp_dt = datetime.fromisoformat(exp_str)
                if exp_dt < now_utc():
                    conn.execute("DELETE FROM sessions WHERE token = ?", (token,))
                    raise HTTPException(status_code=401, detail="Sessione scaduta")
            except ValueError:
                pass

        ts_now = now_iso()
        conn.execute("UPDATE sessions SET expires_at = ? WHERE token = ?", (future_iso(), token))
        conn.execute("UPDATE users SET last_seen_at = ? WHERE id = ?", (ts_now, row["id"]))

        refreshed = conn.execute(
            """
            SELECT id, username, display_name, avatar, avatar_photo, bio,
                   theme, enter_to_send, last_seen_at, created_at
            FROM users WHERE id = ?
            """,
            (row["id"],),
        ).fetchone()

    return refreshed


class RegisterPayload(BaseModel):
    username: str = Field(..., min_length=2, max_length=32)
    password: str = Field(..., min_length=4, max_length=128)
    display_name: Optional[str] = Field(default=None, max_length=50)


class LoginPayload(BaseModel):
    username: str = Field(..., min_length=2, max_length=32)
    password: str = Field(..., min_length=4, max_length=128)


class ProfilePayload(BaseModel):
    username: Optional[str] = Field(default=None, max_length=32)
    display_name: Optional[str] = Field(default=None, max_length=50)
    avatar: Optional[str] = Field(default=None, max_length=32)
    avatar_photo: Optional[str] = Field(default=None, max_length=5_000_000)
    bio: Optional[str] = Field(default=None, max_length=240)
    theme: Optional[str] = Field(default=None, max_length=16)
    enter_to_send: Optional[bool] = None


class PasswordPayload(BaseModel):
    current_password: str = Field(..., min_length=4, max_length=128)
    new_password: str = Field(..., min_length=4, max_length=128)


class AddContactPayload(BaseModel):
    username: str = Field(..., min_length=2, max_length=32)


class SendMessagePayload(BaseModel):
    recipient_id: int
    content: str = Field(default="", max_length=2000)
    msg_type: str = Field(default="text", max_length=16)
    audio_data: str = Field(default="", max_length=4_000_000)
    audio_duration: int = Field(default=0, ge=0, le=300)
    media_data: str = Field(default="", max_length=16_000_000)
    media_mime: str = Field(default="", max_length=64)
    reply_to_id: Optional[int] = None


class EditMessagePayload(BaseModel):
    content: str = Field(..., min_length=1, max_length=2000)


class ReactionPayload(BaseModel):
    emoji: str = Field(..., min_length=1, max_length=16)


class TypingPayload(BaseModel):
    recipient_id: int
    is_typing: bool = True


class StartCallPayload(BaseModel):
    recipient_id: int
    with_video: bool = False


class CallSignalPayload(BaseModel):
    call_id: str = Field(..., min_length=4, max_length=80)
    signal_type: str = Field(..., min_length=2, max_length=32)
    payload: dict = Field(default_factory=dict)


class EndCallPayload(BaseModel):
    call_id: str = Field(..., min_length=4, max_length=80)
    reason: str = Field(default="ended", max_length=32)
    duration_sec: int = Field(default=0, ge=0, le=86400)


class CreateStatusPayload(BaseModel):
    status_type: str = Field(default="text", max_length=16)
    content: str = Field(default="", max_length=500)
    media_data: str = Field(default="", max_length=8_000_000)
    bg_color: str = Field(default="#5b5ce6", max_length=32)


def cleanup_stale_calls() -> None:
    cutoff = time.time() - CALL_TTL_SECONDS
    stale_ids = [cid for cid, c in CALLS_BY_ID.items() if c.get("updated_at", 0) < cutoff]
    for cid in stale_ids:
        CALLS_BY_ID.pop(cid, None)


def enqueue_signal(target_user_id: int, event: dict) -> None:
    cleanup_stale_calls()
    q = USER_SIGNAL_QUEUE.setdefault(target_user_id, [])
    q.append(event)
    if len(q) > 100:
        del q[:-100]


def record_call_log(
    call_id: str,
    caller_id: int,
    callee_id: int,
    with_video: bool,
    status: str,
    duration_sec: int = 0,
) -> None:
    try:
        with get_conn() as conn:
            existing = conn.execute("SELECT id, status, duration_sec FROM call_logs WHERE call_id = ?", (call_id,)).fetchone()
            if existing:
                final_status = existing["status"]
                if status in ("completed", "rejected", "missed", "cancelled"):
                    final_status = status
                final_dur = max(int(existing["duration_sec"] or 0), int(duration_sec or 0))
                conn.execute(
                    "UPDATE call_logs SET status = ?, duration_sec = ? WHERE id = ?",
                    (final_status, final_dur, existing["id"]),
                )
            else:
                conn.execute(
                    """
                    INSERT INTO call_logs (call_id, caller_id, callee_id, with_video, status, duration_sec, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (call_id, caller_id, callee_id, 1 if with_video else 0, status, max(0, int(duration_sec or 0)), now_iso()),
                )
    except Exception:
        pass


def cleanup_expired_statuses(conn: sqlite3.Connection) -> None:
    conn.execute("DELETE FROM statuses WHERE expires_at <= ?", (now_iso(),))


def compute_presence(last_seen_str: str) -> tuple[bool, str]:
    if not last_seen_str:
        return False, ""
    try:
        seen_dt = datetime.fromisoformat(last_seen_str)
        if seen_dt.tzinfo is None:
            seen_dt = seen_dt.replace(tzinfo=timezone.utc)
        delta = (now_utc() - seen_dt).total_seconds()
        if delta <= ONLINE_WINDOW_SECONDS:
            return True, last_seen_str
        return False, last_seen_str
    except ValueError:
        return False, last_seen_str


def serialize_user(row: sqlite3.Row) -> dict:
    uname = row["username"]
    disp = (row["display_name"] or "").strip() or uname
    seen_raw = row["last_seen_at"] if "last_seen_at" in row.keys() else ""
    photo_raw = row["avatar_photo"] if "avatar_photo" in row.keys() else ""
    created_raw = row["created_at"] if "created_at" in row.keys() else ""
    is_online, last_seen = compute_presence(seen_raw or "")
    return {
        "id": row["id"],
        "username": uname,
        "display_name": disp,
        "avatar": row["avatar"] or "🙂",
        "avatar_photo": photo_raw or "",
        "bio": row["bio"] or "",
        "theme": row["theme"] if row["theme"] in ("light", "dark") else "light",
        "enter_to_send": bool(row["enter_to_send"]),
        "is_online": is_online,
        "last_seen_at": last_seen,
        "created_at": created_raw or "",
    }


def fetch_user_by_id(conn: sqlite3.Connection, user_id: int) -> sqlite3.Row:
    row = conn.execute(
        """
        SELECT id, username, display_name, avatar, avatar_photo, bio,
               theme, enter_to_send, last_seen_at, created_at
        FROM users WHERE id = ?
        """,
        (user_id,),
    ).fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="Utente non trovato")
    return row


def get_visible_partner_ids(conn: sqlite3.Connection, uid: int) -> list[int]:
    rows = conn.execute(
        """
        SELECT DISTINCT other_id FROM (
            SELECT contact_id AS other_id FROM contacts WHERE user_id = ?
            UNION
            SELECT recipient_id AS other_id FROM messages WHERE sender_id = ?
            UNION
            SELECT sender_id AS other_id FROM messages WHERE recipient_id = ?
        )
        WHERE other_id != ?
        """,
        (uid, uid, uid, uid),
    ).fetchall()
    return [int(r["other_id"]) for r in rows]


def serialize_status_row(conn: sqlite3.Connection, row: sqlite3.Row, viewer_id: int) -> dict:
    sid = row["id"]
    owner_id = row["user_id"]
    viewed_row = conn.execute(
        "SELECT 1 FROM status_views WHERE status_id = ? AND viewer_id = ?",
        (sid, viewer_id),
    ).fetchone()

    viewers = []
    if owner_id == viewer_id:
        v_rows = conn.execute(
            """
            SELECT sv.viewed_at, u.id, u.username, u.display_name, u.avatar, u.avatar_photo
            FROM status_views sv
            JOIN users u ON u.id = sv.viewer_id
            WHERE sv.status_id = ? AND sv.viewer_id != ?
            ORDER BY sv.viewed_at DESC
            """,
            (sid, viewer_id),
        ).fetchall()
        for vr in v_rows:
            viewers.append(
                {
                    "id": vr["id"],
                    "username": vr["username"],
                    "display_name": (vr["display_name"] or "").strip() or vr["username"],
                    "avatar": vr["avatar"] or "🙂",
                    "avatar_photo": vr["avatar_photo"] or "",
                    "viewed_at": vr["viewed_at"],
                }
            )

    return {
        "id": sid,
        "user_id": owner_id,
        "status_type": row["status_type"] or "text",
        "content": row["content"] or "",
        "media_data": row["media_data"] or "",
        "bg_color": row["bg_color"] or "#5b5ce6",
        "created_at": row["created_at"],
        "expires_at": row["expires_at"],
        "viewed_by_me": True if owner_id == viewer_id else bool(viewed_row),
        "view_count": len(viewers),
        "viewers": viewers,
    }


def parse_reactions(raw_json: Optional[str], current_user_id: int) -> list[dict]:
    if not raw_json:
        return []
    try:
        parsed = json.loads(raw_json)
    except Exception:
        return []
    if not isinstance(parsed, dict):
        return []

    out = []
    for emoji in ALLOWED_REACTIONS:
        users_list = parsed.get(emoji)
        if isinstance(users_list, list):
            clean_ids = []
            for item in users_list:
                try:
                    clean_ids.append(int(item))
                except (TypeError, ValueError):
                    continue
            if clean_ids:
                out.append(
                    {
                        "emoji": emoji,
                        "count": len(clean_ids),
                        "reacted_by_me": current_user_id in clean_ids,
                    }
                )
    return out


def build_reply_preview(conn: sqlite3.Connection, reply_to_id: Optional[int]) -> Optional[dict]:
    if not reply_to_id:
        return None
    ref = conn.execute(
        """
        SELECT m.id, m.sender_id, m.content, m.msg_type, m.deleted,
               u.username AS sender_username, u.display_name AS sender_display
        FROM messages m
        JOIN users u ON u.id = m.sender_id
        WHERE m.id = ?
        """,
        (reply_to_id,),
    ).fetchone()
    if not ref:
        return None

    sender_name = (ref["sender_display"] or "").strip() or ref["sender_username"]
    if ref["deleted"]:
        snippet = "🚫 Messaggio eliminato"
    elif ref["msg_type"] == "audio":
        snippet = "🎤 Messaggio vocale"
    elif ref["msg_type"] == "image":
        snippet = f"📷 Foto{(': ' + ref['content']) if ref['content'] else ''}"
    elif ref["msg_type"] == "video":
        snippet = f"🎬 Video{(': ' + ref['content']) if ref['content'] else ''}"
    else:
        snippet = ref["content"]

    return {
        "id": ref["id"],
        "sender_id": ref["sender_id"],
        "sender_name": sender_name,
        "snippet": snippet[:120],
    }


def serialize_message(conn: sqlite3.Connection, row: sqlite3.Row, viewer_id: int) -> dict:
    is_del = bool(row["deleted"])
    mtype = "text" if is_del else (row["msg_type"] or "text")
    edited_raw = row["edited_at"] if "edited_at" in row.keys() else None
    reactions_raw = row["reactions_json"] if "reactions_json" in row.keys() else "{}"
    read_raw = row["read_at"] if "read_at" in row.keys() else None

    return {
        "id": row["id"],
        "sender_id": row["sender_id"],
        "recipient_id": row["recipient_id"],
        "content": "🚫 Questo messaggio è stato eliminato" if is_del else row["content"],
        "msg_type": mtype,
        "audio_data": "" if is_del else (row["audio_data"] or ""),
        "audio_duration": 0 if is_del else (row["audio_duration"] or 0),
        "media_data": "" if is_del else (row["media_data"] or ""),
        "media_mime": "" if is_del else (row["media_mime"] or ""),
        "reply_to": build_reply_preview(conn, row["reply_to_id"]),
        "deleted": is_del,
        "edited_at": None if is_del else edited_raw,
        "reactions": [] if is_del else parse_reactions(reactions_raw, viewer_id),
        "read_at": read_raw,
        "is_read": bool(read_raw),
        "created_at": row["created_at"],
        "from_me": row["sender_id"] == viewer_id,
    }


@app.post("/api/register")
@app.post("/api/registrati")
def register(payload: RegisterPayload):
    clean_username = normalize_username(payload.username)
    clean_display = (payload.display_name or "").strip() or clean_username

    with get_conn() as conn:
        existing = conn.execute("SELECT id FROM users WHERE username = ?", (clean_username,)).fetchone()
        if existing:
            raise HTTPException(status_code=409, detail="Questo nome utente è già in uso")

        pw_hash = hash_password(payload.password)
        created = now_iso()
        cur = conn.execute(
            """
            INSERT INTO users (
                username, display_name, password_hash, avatar, avatar_photo,
                bio, theme, enter_to_send, last_seen_at, created_at
            )
            VALUES (?, ?, ?, '🙂', '', 'Disponibile su Filo', 'light', 1, ?, ?)
            """,
            (clean_username, clean_display, pw_hash, created, created),
        )
        user_id = cur.lastrowid
        token = secrets.token_urlsafe(32)
        conn.execute(
            "INSERT INTO sessions (token, user_id, created_at, expires_at) VALUES (?, ?, ?, ?)",
            (token, user_id, created, future_iso()),
        )
        user_row = fetch_user_by_id(conn, user_id)

    return {"token": token, "user": serialize_user(user_row)}


@app.post("/api/login")
@app.post("/api/accedi")
def login(payload: LoginPayload):
    clean_username = normalize_username(payload.username)
    with get_conn() as conn:
        user_row = conn.execute(
            """
            SELECT id, username, display_name, password_hash, avatar, avatar_photo,
                   bio, theme, enter_to_send, last_seen_at, created_at
            FROM users WHERE username = ?
            """,
            (clean_username,),
        ).fetchone()
        if not user_row or not verify_password(payload.password, user_row["password_hash"]):
            raise HTTPException(status_code=401, detail="Nome utente o password non validi")

        ts_now = now_iso()
        conn.execute("UPDATE users SET last_seen_at = ? WHERE id = ?", (ts_now, user_row["id"]))
        token = secrets.token_urlsafe(32)
        conn.execute(
            "INSERT INTO sessions (token, user_id, created_at, expires_at) VALUES (?, ?, ?, ?)",
            (token, user_row["id"], ts_now, future_iso()),
        )
        fresh = fetch_user_by_id(conn, user_row["id"])

    return {"token": token, "user": serialize_user(fresh)}


@app.post("/api/logout")
def logout(
    authorization: Optional[str] = Header(default=None),
    x_token: Optional[str] = Header(default=None),
):
    token = extract_token(authorization, x_token)
    if token:
        with get_conn() as conn:
            sess = conn.execute("SELECT user_id FROM sessions WHERE token = ?", (token,)).fetchone()
            if sess:
                past_seen = (now_utc() - timedelta(seconds=ONLINE_WINDOW_SECONDS + 10)).isoformat()
                conn.execute("UPDATE users SET last_seen_at = ? WHERE id = ?", (past_seen, sess["user_id"]))
            conn.execute("DELETE FROM sessions WHERE token = ?", (token,))
    return {"ok": True}


@app.get("/api/me")
def me(current_user: sqlite3.Row = Depends(get_current_user)):
    return {"user": serialize_user(current_user)}


@app.get("/api/users/{user_id}")
def get_user_profile(user_id: int, current_user: sqlite3.Row = Depends(get_current_user)):
    uid = current_user["id"]
    with get_conn() as conn:
        cleanup_expired_statuses(conn)
        target = fetch_user_by_id(conn, user_id)
        is_contact = bool(
            conn.execute(
                "SELECT 1 FROM contacts WHERE user_id = ? AND contact_id = ?",
                (uid, user_id),
            ).fetchone()
        )
        st_rows = conn.execute(
            """
            SELECT id, user_id, status_type, content, media_data, bg_color, created_at, expires_at
            FROM statuses
            WHERE user_id = ? AND expires_at > ?
            ORDER BY id ASC
            """,
            (user_id, now_iso()),
        ).fetchall()
        active_statuses = [serialize_status_row(conn, r, uid) for r in st_rows]

    return {
        "user": serialize_user(target),
        "is_contact": is_contact,
        "statuses": active_statuses,
    }


@app.put("/api/profile")
@app.patch("/api/profile")
@app.post("/api/profile")
def update_profile(payload: ProfilePayload, current_user: sqlite3.Row = Depends(get_current_user)):
    uid = current_user["id"]
    with get_conn() as conn:
        new_username = current_user["username"]
        if payload.username is not None:
            candidate_username = normalize_username(payload.username)
            conflict = conn.execute(
                "SELECT id FROM users WHERE username = ? AND id != ?",
                (candidate_username, uid),
            ).fetchone()
            if conflict:
                raise HTTPException(status_code=409, detail="Questo nome utente è già in uso")
            new_username = candidate_username

        new_display = (
            payload.display_name.strip()
            if payload.display_name is not None and payload.display_name.strip()
            else (current_user["display_name"] or new_username)
        )
        new_avatar = (
            payload.avatar.strip()
            if payload.avatar is not None and payload.avatar.strip()
            else current_user["avatar"]
        )

        new_photo = current_user["avatar_photo"] or ""
        if payload.avatar_photo is not None:
            cleaned_photo = payload.avatar_photo.strip()
            if cleaned_photo and not cleaned_photo.startswith("data:image/"):
                raise HTTPException(status_code=400, detail="Formato immagine profilo non valido")
            new_photo = cleaned_photo

        new_bio = payload.bio.strip() if payload.bio is not None else current_user["bio"]

        new_theme = current_user["theme"]
        if payload.theme is not None:
            if payload.theme not in ("light", "dark"):
                raise HTTPException(status_code=400, detail="Tema non valido")
            new_theme = payload.theme

        new_enter = (
            (1 if payload.enter_to_send else 0)
            if payload.enter_to_send is not None
            else current_user["enter_to_send"]
        )

        conn.execute(
            """
            UPDATE users
            SET username = ?, display_name = ?, avatar = ?, avatar_photo = ?,
                bio = ?, theme = ?, enter_to_send = ?
            WHERE id = ?
            """,
            (new_username, new_display, new_avatar, new_photo, new_bio, new_theme, new_enter, uid),
        )
        updated = fetch_user_by_id(conn, uid)

    return {"user": serialize_user(updated)}


@app.post("/api/password")
def change_password(payload: PasswordPayload, current_user: sqlite3.Row = Depends(get_current_user)):
    uid = current_user["id"]
    with get_conn() as conn:
        row = conn.execute("SELECT password_hash FROM users WHERE id = ?", (uid,)).fetchone()
        if not row or not verify_password(payload.current_password, row["password_hash"]):
            raise HTTPException(status_code=400, detail="La password attuale non è corretta")
        conn.execute(
            "UPDATE users SET password_hash = ? WHERE id = ?",
            (hash_password(payload.new_password), uid),
        )
    return {"ok": True}


@app.delete("/api/account")
def delete_account(current_user: sqlite3.Row = Depends(get_current_user)):
    uid = current_user["id"]
    with get_conn() as conn:
        conn.execute("DELETE FROM status_views WHERE viewer_id = ?", (uid,))
        conn.execute("DELETE FROM statuses WHERE user_id = ?", (uid,))
        conn.execute("DELETE FROM call_logs WHERE caller_id = ? OR callee_id = ?", (uid, uid))
        conn.execute("DELETE FROM messages WHERE sender_id = ? OR recipient_id = ?", (uid, uid))
        conn.execute("DELETE FROM contacts WHERE user_id = ? OR contact_id = ?", (uid, uid))
        conn.execute("DELETE FROM sessions WHERE user_id = ?", (uid,))
        conn.execute("DELETE FROM users WHERE id = ?", (uid,))
    return {"ok": True}


@app.get("/api/statuses")
def list_statuses(current_user: sqlite3.Row = Depends(get_current_user)):
    uid = current_user["id"]
    with get_conn() as conn:
        cleanup_expired_statuses(conn)
        ts_now = now_iso()

        my_rows = conn.execute(
            """
            SELECT id, user_id, status_type, content, media_data, bg_color, created_at, expires_at
            FROM statuses
            WHERE user_id = ? AND expires_at > ?
            ORDER BY id ASC
            """,
            (uid, ts_now),
        ).fetchall()
        my_statuses = [serialize_status_row(conn, r, uid) for r in my_rows]

        partner_ids = get_visible_partner_ids(conn, uid)
        contact_groups = []
        for pid in partner_ids:
            p_rows = conn.execute(
                """
                SELECT id, user_id, status_type, content, media_data, bg_color, created_at, expires_at
                FROM statuses
                WHERE user_id = ? AND expires_at > ?
                ORDER BY id ASC
                """,
                (pid, ts_now),
            ).fetchall()
            if not p_rows:
                continue
            p_user = fetch_user_by_id(conn, pid)
            serialized_list = [serialize_status_row(conn, r, uid) for r in p_rows]
            has_unseen = any(not s["viewed_by_me"] for s in serialized_list)
            latest_at = serialized_list[-1]["created_at"]
            contact_groups.append(
                {
                    "user": serialize_user(p_user),
                    "statuses": serialized_list,
                    "has_unseen": has_unseen,
                    "latest_at": latest_at,
                }
            )

        contact_groups.sort(key=lambda g: (not g["has_unseen"], -(datetime.fromisoformat(g["latest_at"]).timestamp())))

    return {
        "my_statuses": my_statuses,
        "contact_statuses": contact_groups,
    }


@app.post("/api/statuses")
def create_status(payload: CreateStatusPayload, current_user: sqlite3.Row = Depends(get_current_user)):
    uid = current_user["id"]
    stype = payload.status_type if payload.status_type in ("text", "image") else "text"
    text = payload.content.strip()
    media = payload.media_data.strip()
    bg = payload.bg_color.strip() or "#5b5ce6"

    if stype == "image":
        if not media.startswith("data:image/"):
            raise HTTPException(status_code=400, detail="Immagine stato non valida")
    else:
        media = ""
        if not text:
            raise HTTPException(status_code=400, detail="Scrivi un testo per il tuo stato")

    created_dt = now_utc()
    expires_dt = created_dt + timedelta(hours=STATUS_TTL_HOURS)

    with get_conn() as conn:
        cleanup_expired_statuses(conn)
        cur = conn.execute(
            """
            INSERT INTO statuses (user_id, status_type, content, media_data, bg_color, created_at, expires_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (uid, stype, text, media, bg, created_dt.isoformat(), expires_dt.isoformat()),
        )
        sid = cur.lastrowid
        row = conn.execute(
            """
            SELECT id, user_id, status_type, content, media_data, bg_color, created_at, expires_at
            FROM statuses WHERE id = ?
            """,
            (sid,),
        ).fetchone()
        serialized = serialize_status_row(conn, row, uid)

    return {"status": serialized}


@app.post("/api/statuses/{status_id}/view")
def mark_status_viewed(status_id: int, current_user: sqlite3.Row = Depends(get_current_user)):
    uid = current_user["id"]
    with get_conn() as conn:
        cleanup_expired_statuses(conn)
        row = conn.execute(
            "SELECT id, user_id FROM statuses WHERE id = ? AND expires_at > ?",
            (status_id, now_iso()),
        ).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Stato non trovato o scaduto")
        if row["user_id"] != uid:
            conn.execute(
                "INSERT OR IGNORE INTO status_views (status_id, viewer_id, viewed_at) VALUES (?, ?, ?)",
                (status_id, uid, now_iso()),
            )
    return {"ok": True}


@app.delete("/api/statuses/{status_id}")
def delete_status(status_id: int, current_user: sqlite3.Row = Depends(get_current_user)):
    uid = current_user["id"]
    with get_conn() as conn:
        row = conn.execute("SELECT id, user_id FROM statuses WHERE id = ?", (status_id,)).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Stato non trovato")
        if row["user_id"] != uid:
            raise HTTPException(status_code=403, detail="Puoi eliminare solo i tuoi stati")
        conn.execute("DELETE FROM status_views WHERE status_id = ?", (status_id,))
        conn.execute("DELETE FROM statuses WHERE id = ?", (status_id,))
    return {"ok": True}


@app.get("/api/contacts")
def list_contacts(current_user: sqlite3.Row = Depends(get_current_user)):
    uid = current_user["id"]
    with get_conn() as conn:
        rows = conn.execute(
            """
            SELECT u.id, u.username, u.display_name, u.avatar, u.avatar_photo,
                   u.bio, u.theme, u.enter_to_send, u.last_seen_at, u.created_at
            FROM contacts c
            JOIN users u ON u.id = c.contact_id
            WHERE c.user_id = ?
            ORDER BY u.username COLLATE NOCASE ASC
            """,
            (uid,),
        ).fetchall()
    return {"contacts": [serialize_user(r) for r in rows]}


@app.post("/api/contacts")
@app.post("/api/contacts/add")
def add_contact(payload: AddContactPayload, current_user: sqlite3.Row = Depends(get_current_user)):
    target_name = normalize_username(payload.username)
    with get_conn() as conn:
        target = conn.execute(
            """
            SELECT id, username, display_name, avatar, avatar_photo,
                   bio, theme, enter_to_send, last_seen_at, created_at
            FROM users WHERE username = ?
            """,
            (target_name,),
        ).fetchone()
        if not target:
            raise HTTPException(status_code=404, detail="Nessun utente trovato con questo nome utente esatto")
        if target["id"] == current_user["id"]:
            raise HTTPException(status_code=400, detail="Non puoi aggiungere te stesso")

        conn.execute(
            "INSERT OR IGNORE INTO contacts (user_id, contact_id, created_at) VALUES (?, ?, ?)",
            (current_user["id"], target["id"], now_iso()),
        )

    return {"contact": serialize_user(target)}


@app.delete("/api/contacts/{contact_id}")
def remove_contact(contact_id: int, current_user: sqlite3.Row = Depends(get_current_user)):
    uid = current_user["id"]
    with get_conn() as conn:
        conn.execute("DELETE FROM contacts WHERE user_id = ? AND contact_id = ?", (uid, contact_id))
    return {"ok": True}


@app.delete("/api/chats/{other_user_id}/messages")
def clear_chat_messages(other_user_id: int, current_user: sqlite3.Row = Depends(get_current_user)):
    uid = current_user["id"]
    with get_conn() as conn:
        fetch_user_by_id(conn, other_user_id)
        conn.execute(
            """
            DELETE FROM messages
            WHERE (sender_id = ? AND recipient_id = ?)
               OR (sender_id = ? AND recipient_id = ?)
            """,
            (uid, other_user_id, other_user_id, uid),
        )
    return {"ok": True}


@app.post("/api/typing")
def set_typing(payload: TypingPayload, current_user: sqlite3.Row = Depends(get_current_user)):
    key = (current_user["id"], payload.recipient_id)
    if payload.is_typing:
        TYPING_STATE[key] = now_utc().timestamp()
    else:
        TYPING_STATE.pop(key, None)
    return {"ok": True}


def is_user_typing(sender_id: int, recipient_id: int) -> bool:
    ts = TYPING_STATE.get((sender_id, recipient_id))
    if not ts:
        return False
    if now_utc().timestamp() - ts <= 4.5:
        return True
    TYPING_STATE.pop((sender_id, recipient_id), None)
    return False


@app.get("/api/calls")
def list_call_logs(current_user: sqlite3.Row = Depends(get_current_user)):
    uid = current_user["id"]
    with get_conn() as conn:
        rows = conn.execute(
            """
            SELECT cl.id, cl.call_id, cl.caller_id, cl.callee_id, cl.with_video,
                   cl.status, cl.duration_sec, cl.created_at,
                   u.id AS peer_id, u.username AS peer_username, u.display_name AS peer_display,
                   u.avatar AS peer_avatar, u.avatar_photo AS peer_avatar_photo,
                   u.bio AS peer_bio, u.theme AS peer_theme, u.enter_to_send AS peer_enter,
                   u.last_seen_at AS peer_seen, u.created_at AS peer_created
            FROM call_logs cl
            JOIN users u ON u.id = CASE WHEN cl.caller_id = ? THEN cl.callee_id ELSE cl.caller_id END
            WHERE cl.caller_id = ? OR cl.callee_id = ?
            ORDER BY cl.id DESC
            LIMIT 60
            """,
            (uid, uid, uid),
        ).fetchall()

        logs = []
        for r in rows:
            peer_obj = {
                "id": r["peer_id"],
                "username": r["peer_username"],
                "display_name": (r["peer_display"] or "").strip() or r["peer_username"],
                "avatar": r["peer_avatar"] or "🙂",
                "avatar_photo": r["peer_avatar_photo"] or "",
                "bio": r["peer_bio"] or "",
                "theme": r["peer_theme"] if r["peer_theme"] in ("light", "dark") else "light",
                "enter_to_send": bool(r["peer_enter"]),
                "is_online": compute_presence(r["peer_seen"] or "")[0],
                "last_seen_at": r["peer_seen"] or "",
                "created_at": r["peer_created"] or "",
            }
            logs.append(
                {
                    "id": r["id"],
                    "call_id": r["call_id"],
                    "outgoing": r["caller_id"] == uid,
                    "with_video": bool(r["with_video"]),
                    "status": r["status"],
                    "duration_sec": int(r["duration_sec"] or 0),
                    "created_at": r["created_at"],
                    "peer": peer_obj,
                }
            )

    return {"calls": logs}


@app.delete("/api/calls")
def clear_call_logs(current_user: sqlite3.Row = Depends(get_current_user)):
    uid = current_user["id"]
    with get_conn() as conn:
        conn.execute("DELETE FROM call_logs WHERE caller_id = ? OR callee_id = ?", (uid, uid))
    return {"ok": True}


@app.post("/api/call/start")
def start_call(payload: StartCallPayload, current_user: sqlite3.Row = Depends(get_current_user)):
    uid = current_user["id"]
    if payload.recipient_id == uid:
        raise HTTPException(status_code=400, detail="Non puoi chiamare te stesso")

    with get_conn() as conn:
        recipient = fetch_user_by_id(conn, payload.recipient_id)

    cleanup_stale_calls()
    call_id = secrets.token_urlsafe(12)
    now_ts = time.time()
    CALLS_BY_ID[call_id] = {
        "call_id": call_id,
        "caller_id": uid,
        "callee_id": recipient["id"],
        "with_video": bool(payload.with_video),
        "status": "ringing",
        "connected_at": None,
        "updated_at": now_ts,
    }
    record_call_log(call_id, uid, recipient["id"], bool(payload.with_video), "missed", 0)

    enqueue_signal(
        recipient["id"],
        {
            "event": "incoming_call",
            "call_id": call_id,
            "from_user": serialize_user(current_user),
            "with_video": bool(payload.with_video),
        },
    )

    return {"call_id": call_id, "recipient": serialize_user(recipient), "with_video": bool(payload.with_video)}


@app.post("/api/call/signal")
def send_call_signal(payload: CallSignalPayload, current_user: sqlite3.Row = Depends(get_current_user)):
    uid = current_user["id"]
    cleanup_stale_calls()
    call = CALLS_BY_ID.get(payload.call_id)
    if not call:
        raise HTTPException(status_code=404, detail="Chiamata non trovata o terminata")
    if uid not in (call["caller_id"], call["callee_id"]):
        raise HTTPException(status_code=403, detail="Non autorizzato per questa chiamata")

    peer_id = call["callee_id"] if uid == call["caller_id"] else call["caller_id"]
    call["updated_at"] = time.time()

    if payload.signal_type == "accept":
        call["status"] = "active"
        if not call.get("connected_at"):
            call["connected_at"] = time.time()
        record_call_log(payload.call_id, call["caller_id"], call["callee_id"], call["with_video"], "completed", 0)
    elif payload.signal_type == "reject":
        call["status"] = "rejected"
        record_call_log(payload.call_id, call["caller_id"], call["callee_id"], call["with_video"], "rejected", 0)

    enqueue_signal(
        peer_id,
        {
            "event": "call_signal",
            "call_id": payload.call_id,
            "from_user_id": uid,
            "signal_type": payload.signal_type,
            "payload": payload.payload,
        },
    )
    return {"ok": True}


@app.post("/api/call/end")
def end_call(payload: EndCallPayload, current_user: sqlite3.Row = Depends(get_current_user)):
    uid = current_user["id"]
    call = CALLS_BY_ID.get(payload.call_id)
    if call and uid in (call["caller_id"], call["callee_id"]):
        peer_id = call["callee_id"] if uid == call["caller_id"] else call["caller_id"]
        dur = int(payload.duration_sec or 0)
        if dur <= 0 and call.get("connected_at"):
            dur = max(1, int(time.time() - call["connected_at"]))
        final_status = "completed" if (call.get("status") == "active" or dur > 0) else "cancelled"
        call["status"] = "ended"
        call["updated_at"] = time.time()
        record_call_log(payload.call_id, call["caller_id"], call["callee_id"], call["with_video"], final_status, dur)
        enqueue_signal(
            peer_id,
            {
                "event": "call_ended",
                "call_id": payload.call_id,
                "from_user_id": uid,
                "reason": payload.reason,
            },
        )
    return {"ok": True}


@app.get("/api/call/poll")
def poll_call_signals(current_user: sqlite3.Row = Depends(get_current_user)):
    uid = current_user["id"]
    cleanup_stale_calls()
    events = USER_SIGNAL_QUEUE.pop(uid, [])
    return {"events": events}


@app.get("/api/chats")
def list_chats(current_user: sqlite3.Row = Depends(get_current_user)):
    uid = current_user["id"]
    with get_conn() as conn:
        cleanup_expired_statuses(conn)
        ts_now = now_iso()
        partner_ids = get_visible_partner_ids(conn, uid)

        chats = []
        for oid in partner_ids:
            user_row = conn.execute(
                """
                SELECT id, username, display_name, avatar, avatar_photo,
                       bio, theme, enter_to_send, last_seen_at, created_at
                FROM users WHERE id = ?
                """,
                (oid,),
            ).fetchone()
            if not user_row:
                continue

            last_msg = conn.execute(
                """
                SELECT id, sender_id, recipient_id, content, msg_type, deleted, created_at
                FROM messages
                WHERE (sender_id = ? AND recipient_id = ?)
                   OR (sender_id = ? AND recipient_id = ?)
                ORDER BY id DESC
                LIMIT 1
                """,
                (uid, oid, oid, uid),
            ).fetchone()

            unread_row = conn.execute(
                """
                SELECT COUNT(*) AS cnt
                FROM messages
                WHERE sender_id = ? AND recipient_id = ? AND read_at IS NULL AND deleted = 0
                """,
                (oid, uid),
            ).fetchone()

            active_st_cnt = conn.execute(
                "SELECT COUNT(*) AS cnt FROM statuses WHERE user_id = ? AND expires_at > ?",
                (oid, ts_now),
            ).fetchone()

            preview = ""
            if last_msg:
                if last_msg["deleted"]:
                    preview = "🚫 Messaggio eliminato"
                elif last_msg["msg_type"] == "audio":
                    preview = "🎤 Messaggio vocale"
                elif last_msg["msg_type"] == "image":
                    preview = f"📷 Foto{(': ' + last_msg['content']) if last_msg['content'] else ''}"
                elif last_msg["msg_type"] == "video":
                    preview = f"🎬 Video{(': ' + last_msg['content']) if last_msg['content'] else ''}"
                else:
                    preview = last_msg["content"]

            serialized = serialize_user(user_row)
            chats.append(
                {
                    **serialized,
                    "user": serialized,
                    "has_status": int(active_st_cnt["cnt"] if active_st_cnt else 0) > 0,
                    "is_typing": is_user_typing(oid, uid),
                    "unread_count": int(unread_row["cnt"] if unread_row else 0),
                    "last_message": preview,
                    "last_message_id": last_msg["id"] if last_msg else 0,
                    "last_message_at": last_msg["created_at"] if last_msg else "",
                    "last_sender_id": last_msg["sender_id"] if last_msg else None,
                }
            )

        chats.sort(key=lambda c: c["last_message_at"] or "", reverse=True)

    return {"chats": chats}


@app.get("/api/messages/{other_user_id}")
def get_messages(other_user_id: int, current_user: sqlite3.Row = Depends(get_current_user)):
    uid = current_user["id"]
    with get_conn() as conn:
        partner = fetch_user_by_id(conn, other_user_id)

        conn.execute(
            """
            UPDATE messages
            SET read_at = ?
            WHERE sender_id = ? AND recipient_id = ? AND read_at IS NULL
            """,
            (now_iso(), other_user_id, uid),
        )

        rows = conn.execute(
            """
            SELECT id, sender_id, recipient_id, content, msg_type,
                   audio_data, audio_duration, media_data, media_mime,
                   reply_to_id, deleted, edited_at, reactions_json, read_at, created_at
            FROM messages
            WHERE (sender_id = ? AND recipient_id = ?)
               OR (sender_id = ? AND recipient_id = ?)
            ORDER BY id ASC
            """,
            (uid, other_user_id, other_user_id, uid),
        ).fetchall()

        serialized_msgs = [serialize_message(conn, r, uid) for r in rows]

    return {
        "partner": serialize_user(partner),
        "partner_typing": is_user_typing(other_user_id, uid),
        "messages": serialized_msgs,
    }


@app.post("/api/messages")
def send_message(payload: SendMessagePayload, current_user: sqlite3.Row = Depends(get_current_user)):
    uid = current_user["id"]
    msg_type = payload.msg_type if payload.msg_type in ("text", "audio", "image", "video") else "text"

    text = payload.content.strip()
    audio_data = ""
    audio_duration = 0
    media_data = ""
    media_mime = ""

    if msg_type == "audio":
        if not payload.audio_data.startswith("data:audio/"):
            raise HTTPException(status_code=400, detail="Formato audio non valido")
        text = ""
        audio_data = payload.audio_data
        audio_duration = payload.audio_duration
    elif msg_type == "image":
        if not payload.media_data.startswith("data:image/"):
            raise HTTPException(status_code=400, detail="Formato immagine non valido")
        media_data = payload.media_data
        media_mime = payload.media_mime or "image/jpeg"
    elif msg_type == "video":
        if not payload.media_data.startswith("data:video/"):
            raise HTTPException(status_code=400, detail="Formato video non valido")
        media_data = payload.media_data
        media_mime = payload.media_mime or "video/mp4"
    else:
        if not text:
            raise HTTPException(status_code=400, detail="Il messaggio non può essere vuoto")

    with get_conn() as conn:
        recipient = fetch_user_by_id(conn, payload.recipient_id)
        if recipient["id"] == uid:
            raise HTTPException(status_code=400, detail="Non puoi inviare messaggi a te stesso")

        reply_id: Optional[int] = None
        if payload.reply_to_id is not None:
            ref = conn.execute(
                """
                SELECT id FROM messages
                WHERE id = ?
                  AND ((sender_id = ? AND recipient_id = ?) OR (sender_id = ? AND recipient_id = ?))
                """,
                (payload.reply_to_id, uid, recipient["id"], recipient["id"], uid),
            ).fetchone()
            if ref:
                reply_id = ref["id"]

        created = now_iso()
        cur = conn.execute(
            """
            INSERT INTO messages (
                sender_id, recipient_id, content, msg_type,
                audio_data, audio_duration, media_data, media_mime,
                reply_to_id, deleted, edited_at, reactions_json, created_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, NULL, '{}', ?)
            """,
            (
                uid,
                recipient["id"],
                text,
                msg_type,
                audio_data,
                audio_duration,
                media_data,
                media_mime,
                reply_id,
                created,
            ),
        )
        conn.execute(
            "INSERT OR IGNORE INTO contacts (user_id, contact_id, created_at) VALUES (?, ?, ?)",
            (uid, recipient["id"], created),
        )
        TYPING_STATE.pop((uid, recipient["id"]), None)
        msg_id = cur.lastrowid
        inserted = conn.execute(
            """
            SELECT id, sender_id, recipient_id, content, msg_type,
                   audio_data, audio_duration, media_data, media_mime,
                   reply_to_id, deleted, edited_at, reactions_json, read_at, created_at
            FROM messages WHERE id = ?
            """,
            (msg_id,),
        ).fetchone()

    return {"message": serialize_message(conn, inserted, uid)}


@app.patch("/api/messages/{message_id}")
@app.put("/api/messages/{message_id}")
def edit_message(
    message_id: int,
    payload: EditMessagePayload,
    current_user: sqlite3.Row = Depends(get_current_user),
):
    uid = current_user["id"]
    new_text = payload.content.strip()
    if not new_text:
        raise HTTPException(status_code=400, detail="Il messaggio non può essere vuoto")

    with get_conn() as conn:
        row = conn.execute(
            """
            SELECT id, sender_id, recipient_id, content, msg_type,
                   audio_data, audio_duration, media_data, media_mime,
                   reply_to_id, deleted, edited_at, reactions_json, read_at, created_at
            FROM messages WHERE id = ?
            """,
            (message_id,),
        ).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Messaggio non trovato")
        if row["sender_id"] != uid:
            raise HTTPException(status_code=403, detail="Puoi modificare solo i tuoi messaggi")
        if row["deleted"]:
            raise HTTPException(status_code=400, detail="Non puoi modificare un messaggio eliminato")
        if (row["msg_type"] or "text") != "text":
            raise HTTPException(status_code=400, detail="Puoi modificare solo i messaggi di testo")

        edited_ts = now_iso()
        conn.execute(
            "UPDATE messages SET content = ?, edited_at = ? WHERE id = ?",
            (new_text, edited_ts, message_id),
        )
        updated = conn.execute(
            """
            SELECT id, sender_id, recipient_id, content, msg_type,
                   audio_data, audio_duration, media_data, media_mime,
                   reply_to_id, deleted, edited_at, reactions_json, read_at, created_at
            FROM messages WHERE id = ?
            """,
            (message_id,),
        ).fetchone()

    return {"message": serialize_message(conn, updated, uid)}


@app.post("/api/messages/{message_id}/reaction")
def toggle_reaction(
    message_id: int,
    payload: ReactionPayload,
    current_user: sqlite3.Row = Depends(get_current_user),
):
    uid = current_user["id"]
    emoji = payload.emoji.strip()
    if emoji not in ALLOWED_REACTIONS:
        raise HTTPException(status_code=400, detail="Reazione non supportata")

    with get_conn() as conn:
        row = conn.execute(
            """
            SELECT id, sender_id, recipient_id, content, msg_type,
                   audio_data, audio_duration, media_data, media_mime,
                   reply_to_id, deleted, edited_at, reactions_json, read_at, created_at
            FROM messages WHERE id = ?
            """,
            (message_id,),
        ).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Messaggio non trovato")
        if uid not in (row["sender_id"], row["recipient_id"]):
            raise HTTPException(status_code=403, detail="Non puoi reagire a questo messaggio")
        if row["deleted"]:
            raise HTTPException(status_code=400, detail="Non puoi reagire a un messaggio eliminato")

        try:
            data = json.loads(row["reactions_json"] or "{}")
            if not isinstance(data, dict):
                data = {}
        except Exception:
            data = {}

        current_list = data.get(emoji)
        if not isinstance(current_list, list):
            current_list = []

        clean_ids = []
        for item in current_list:
            try:
                clean_ids.append(int(item))
            except (TypeError, ValueError):
                continue

        if uid in clean_ids:
            clean_ids = [x for x in clean_ids if x != uid]
        else:
            clean_ids.append(uid)

        if clean_ids:
            data[emoji] = clean_ids
        else:
            data.pop(emoji, None)

        conn.execute(
            "UPDATE messages SET reactions_json = ? WHERE id = ?",
            (json.dumps(data, ensure_ascii=False), message_id),
        )
        updated = conn.execute(
            """
            SELECT id, sender_id, recipient_id, content, msg_type,
                   audio_data, audio_duration, media_data, media_mime,
                   reply_to_id, deleted, edited_at, reactions_json, read_at, created_at
            FROM messages WHERE id = ?
            """,
            (message_id,),
        ).fetchone()

    return {"message": serialize_message(conn, updated, uid)}


@app.delete("/api/messages/{message_id}")
def delete_message(message_id: int, current_user: sqlite3.Row = Depends(get_current_user)):
    uid = current_user["id"]
    with get_conn() as conn:
        row = conn.execute("SELECT id, sender_id FROM messages WHERE id = ?", (message_id,)).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Messaggio non trovato")
        if row["sender_id"] != uid:
            raise HTTPException(status_code=403, detail="Puoi eliminare solo i tuoi messaggi")

        conn.execute(
            """
            UPDATE messages
            SET deleted = 1, edited_at = NULL, reactions_json = '{}',
                content = '', audio_data = '', audio_duration = 0, media_data = '', media_mime = ''
            WHERE id = ?
            """,
            (message_id,),
        )
    return {"ok": True}


@app.get("/sw.js")
def service_worker():
    sw_file = STATIC_DIR / "sw.js"
    if not sw_file.exists():
        raise HTTPException(status_code=404, detail="sw.js non trovato")
    return FileResponse(str(sw_file), media_type="application/javascript")


if STATIC_DIR.exists():
    app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


@app.get("/")
def home():
    index_file = STATIC_DIR / "index.html"
    if not index_file.exists():
        raise HTTPException(status_code=404, detail="index.html non trovato")
    return FileResponse(str(index_file))