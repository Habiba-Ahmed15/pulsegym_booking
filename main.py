import json
import os
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Any, Optional

from fastapi import FastAPI, Header, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool
from pydantic import BaseModel, Field, field_validator

DATABASE_URL = os.getenv("DATABASE_URL", "postgres://pulse:pulse@db:5432/pulsegym")
pool: Optional[ConnectionPool] = None


class APIError(Exception):
    def __init__(self, status_code: int, code: str, message: str):
        self.status_code = status_code
        self.code = code
        self.message = message


def parse_iso_utc(value: str) -> datetime:
    if not isinstance(value, str):
        raise ValueError("Timestamp must be a string")
    normalized = value.replace("Z", "+00:00")
    dt = datetime.fromisoformat(normalized)
    if dt.tzinfo is None:
        raise ValueError("Timestamp must include timezone")
    return dt.astimezone(timezone.utc)


def format_iso_utc(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def init_db(conn):
    with conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS members (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                membership_expires_at TIMESTAMPTZ NOT NULL
            );

            CREATE TABLE IF NOT EXISTS classes (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                capacity INTEGER NOT NULL CHECK (capacity >= 1),
                starts_at TIMESTAMPTZ NOT NULL
            );

            CREATE TABLE IF NOT EXISTS bookings (
                booking_id TEXT PRIMARY KEY,
                class_id TEXT NOT NULL REFERENCES classes(id) ON DELETE CASCADE,
                member_id TEXT NOT NULL REFERENCES members(id) ON DELETE CASCADE,
                status TEXT NOT NULL CHECK (status IN ('booked', 'waitlisted', 'cancelled', 'skipped')),
                created_seq BIGSERIAL NOT NULL
            );

            CREATE UNIQUE INDEX IF NOT EXISTS uq_active_member_class
            ON bookings (class_id, member_id)
            WHERE status IN ('booked', 'waitlisted');

            CREATE TABLE IF NOT EXISTS idempotency_keys (
                idem_key TEXT PRIMARY KEY,
                status_code INTEGER,
                response_body JSONB
            );
        """)
    conn.commit()


@asynccontextmanager
async def lifespan(app: FastAPI):
    global pool
    pool = ConnectionPool(conninfo=DATABASE_URL, min_size=2, max_size=20, open=True)
    with pool.connection() as conn:
        init_db(conn)
    yield
    pool.close()


app = FastAPI(lifespan=lifespan)


@app.exception_handler(APIError)
async def api_error_handler(request: Request, exc: APIError):
    return JSONResponse(
        status_code=exc.status_code,
        content={"error": {"code": exc.code, "message": exc.message}},
    )


@app.exception_handler(RequestValidationError)
async def validation_error_handler(request: Request, exc: RequestValidationError):
    return JSONResponse(
        status_code=400,
        content={"error": {"code": "invalid_request", "message": "Invalid or missing request fields"}},
    )


@app.exception_handler(Exception)
async def generic_error_handler(request: Request, exc: Exception):
    return JSONResponse(
        status_code=400,
        content={"error": {"code": "invalid_request", "message": str(exc)}},
    )


class CreateMemberReq(BaseModel):
    id: str = Field(..., min_length=1)
    name: str = Field(..., min_length=1)
    membership_expires_at: str

    @field_validator("membership_expires_at")
    @classmethod
    def check_ts(cls, v: str) -> str:
        parse_iso_utc(v)
        return v


class PatchMemberReq(BaseModel):
    membership_expires_at: str

    @field_validator("membership_expires_at")
    @classmethod
    def check_ts(cls, v: str) -> str:
        parse_iso_utc(v)
        return v


class CreateClassReq(BaseModel):
    id: str = Field(..., min_length=1)
    name: str = Field(..., min_length=1)
    capacity: int = Field(..., ge=1)
    starts_at: str

    @field_validator("starts_at")
    @classmethod
    def check_ts(cls, v: str) -> str:
        parse_iso_utc(v)
        return v


class CreateBookingReq(BaseModel):
    member_id: str = Field(..., min_length=1)


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/admin/reset", status_code=204)
def admin_reset():
    with pool.connection() as conn:
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute("TRUNCATE TABLE idempotency_keys, bookings, classes, members RESTART IDENTITY CASCADE;")
    return Response(status_code=204)


@app.post("/members", status_code=201)
def create_member(req: CreateMemberReq):
    expires_dt = parse_iso_utc(req.membership_expires_at)
    with pool.connection() as conn:
        with conn.transaction():
            with conn.cursor(row_factory=dict_row) as cur:
                cur.execute(
                    """
                    INSERT INTO members (id, name, membership_expires_at)
                    VALUES (%s, %s, %s)
                    ON CONFLICT (id) DO NOTHING
                    RETURNING id, name, membership_expires_at
                    """,
                    (req.id, req.name, expires_dt),
                )
                row = cur.fetchone()
                if not row:
                    raise APIError(409, "member_exists", f"Member {req.id} already exists")
                return {
                    "id": row["id"],
                    "name": row["name"],
                    "membership_expires_at": format_iso_utc(row["membership_expires_at"]),
                }


@app.patch("/members/{member_id}")
def update_member(member_id: str, req: PatchMemberReq):
    expires_dt = parse_iso_utc(req.membership_expires_at)
    with pool.connection() as conn:
        with conn.transaction():
            with conn.cursor(row_factory=dict_row) as cur:
                cur.execute(
                    """
                    UPDATE members
                    SET membership_expires_at = %s
                    WHERE id = %s
                    RETURNING id, name, membership_expires_at
                    """,
                    (expires_dt, member_id),
                )
                row = cur.fetchone()
                if not row:
                    raise APIError(404, "member_not_found", f"Member {member_id} does not exist")
                return {
                    "id": row["id"],
                    "name": row["name"],
                    "membership_expires_at": format_iso_utc(row["membership_expires_at"]),
                }


@app.post("/classes", status_code=201)
def create_class(req: CreateClassReq):
    starts_dt = parse_iso_utc(req.starts_at)
    with pool.connection() as conn:
        with conn.transaction():
            with conn.cursor(row_factory=dict_row) as cur:
                cur.execute(
                    """
                    INSERT INTO classes (id, name, capacity, starts_at)
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT (id) DO NOTHING
                    RETURNING id, name, capacity, starts_at
                    """,
                    (req.id, req.name, req.capacity, starts_dt),
                )
                row = cur.fetchone()
                if not row:
                    raise APIError(409, "class_exists", f"Class {req.id} already exists")
                return {
                    "id": row["id"],
                    "name": row["name"],
                    "capacity": row["capacity"],
                    "starts_at": format_iso_utc(row["starts_at"]),
                }


@app.post("/classes/{class_id}/bookings")
def book_class(
    class_id: str,
    req: CreateBookingReq,
    idempotency_key: Optional[str] = Header(default=None, alias="Idempotency-Key"),
):
    if not idempotency_key or not idempotency_key.strip():
        raise APIError(400, "invalid_request", "Missing or empty Idempotency-Key header")

    with pool.connection() as conn:
        with conn.transaction():
            with conn.cursor(row_factory=dict_row) as cur:
                cur.execute(
                    "INSERT INTO idempotency_keys (idem_key) VALUES (%s) ON CONFLICT (idem_key) DO NOTHING",
                    (idempotency_key,),
                )
                cur.execute(
                    "SELECT status_code, response_body FROM idempotency_keys WHERE idem_key = %s FOR UPDATE",
                    (idempotency_key,),
                )
                idem_row = cur.fetchone()
                if idem_row and idem_row["response_body"] is not None:
                    return JSONResponse(status_code=200, content=idem_row["response_body"])

                cur.execute("SELECT id, capacity FROM classes WHERE id = %s FOR UPDATE", (class_id,))
                cls_row = cur.fetchone()
                if not cls_row:
                    raise APIError(404, "class_not_found", f"Class {class_id} does not exist")

                cur.execute("SELECT id, membership_expires_at FROM members WHERE id = %s", (req.member_id,))
                mem_row = cur.fetchone()
                if not mem_row:
                    raise APIError(404, "member_not_found", f"Member {req.member_id} does not exist")

                now_utc = datetime.now(timezone.utc)
                if mem_row["membership_expires_at"] <= now_utc:
                    raise APIError(403, "membership_inactive", f"Member {req.member_id} membership is inactive")

                cur.execute(
                    """
                    SELECT booking_id FROM bookings
                    WHERE class_id = %s AND member_id = %s AND status IN ('booked', 'waitlisted')
                    """,
                    (class_id, req.member_id),
                )
                if cur.fetchone():
                    raise APIError(409, "already_booked", f"Member {req.member_id} is already booked or waitlisted")

                cur.execute(
                    "SELECT COUNT(*) AS cnt FROM bookings WHERE class_id = %s AND status = 'booked'",
                    (class_id,),
                )
                booked_count = cur.fetchone()["cnt"]

                booking_id = f"b-{uuid.uuid4().hex[:12]}"
                if booked_count < cls_row["capacity"]:
                    cur.execute(
                        """
                        INSERT INTO bookings (booking_id, class_id, member_id, status)
                        VALUES (%s, %s, %s, 'booked')
                        """,
                        (booking_id, class_id, req.member_id),
                    )
                    resp_body: dict[str, Any] = {
                        "booking_id": booking_id,
                        "class_id": class_id,
                        "member_id": req.member_id,
                        "status": "booked",
                    }
                else:
                    cur.execute(
                        """
                        INSERT INTO bookings (booking_id, class_id, member_id, status)
                        VALUES (%s, %s, %s, 'waitlisted')
                        RETURNING created_seq
                        """,
                        (booking_id, class_id, req.member_id),
                    )
                    seq = cur.fetchone()["created_seq"]
                    cur.execute(
                        """
                        SELECT COUNT(*) AS pos FROM bookings
                        WHERE class_id = %s AND status = 'waitlisted' AND created_seq <= %s
                        """,
                        (class_id, seq),
                    )
                    pos = cur.fetchone()["pos"]
                    resp_body = {
                        "booking_id": booking_id,
                        "class_id": class_id,
                        "member_id": req.member_id,
                        "status": "waitlisted",
                        "waitlist_position": pos,
                    }

                cur.execute(
                    """
                    UPDATE idempotency_keys
                    SET status_code = 201, response_body = %s::jsonb
                    WHERE idem_key = %s
                    """,
                    (json.dumps(resp_body), idempotency_key),
                )
                return JSONResponse(status_code=201, content=resp_body)


@app.delete("/bookings/{booking_id}")
def cancel_booking(booking_id: str):
    with pool.connection() as conn:
        with conn.transaction():
            with conn.cursor(row_factory=dict_row) as cur:
                cur.execute("SELECT booking_id, class_id, status FROM bookings WHERE booking_id = %s", (booking_id,))
                bk = cur.fetchone()
                if not bk:
                    raise APIError(404, "booking_not_found", f"Booking {booking_id} does not exist")

                cur.execute("SELECT id FROM classes WHERE id = %s FOR UPDATE", (bk["class_id"],))

                cur.execute("SELECT booking_id, class_id, status FROM bookings WHERE booking_id = %s", (booking_id,))
                bk = cur.fetchone()
                if bk["status"] == "cancelled":
                    raise APIError(409, "already_cancelled", f"Booking {booking_id} is already cancelled")

                was_booked = bk["status"] == "booked"
                cur.execute("UPDATE bookings SET status = 'cancelled' WHERE booking_id = %s", (booking_id,))

                promoted_id: Optional[str] = None
                if was_booked:
                    now_utc = datetime.now(timezone.utc)
                    cur.execute(
                        """
                        SELECT b.booking_id, m.membership_expires_at
                        FROM bookings b
                        JOIN members m ON b.member_id = m.id
                        WHERE b.class_id = %s AND b.status = 'waitlisted'
                        ORDER BY b.created_seq ASC
                        """,
                        (bk["class_id"],),
                    )
                    waiters = cur.fetchall()
                    for w in waiters:
                        if w["membership_expires_at"] > now_utc:
                            cur.execute(
                                "UPDATE bookings SET status = 'booked' WHERE booking_id = %s",
                                (w["booking_id"],),
                            )
                            promoted_id = w["booking_id"]
                            break
                        else:
                            cur.execute(
                                "UPDATE bookings SET status = 'skipped' WHERE booking_id = %s",
                                (w["booking_id"],),
                            )

                return {
                    "booking_id": booking_id,
                    "status": "cancelled",
                    "promoted_booking_id": promoted_id,
                }


@app.get("/classes/{class_id}")
def get_class(class_id: str):
    with pool.connection() as conn:
        with conn.cursor(row_factory=dict_row) as cur:
            cur.execute("SELECT id, name, capacity FROM classes WHERE id = %s", (class_id,))
            cls_row = cur.fetchone()
            if not cls_row:
                raise APIError(404, "class_not_found", f"Class {class_id} does not exist")

            cur.execute(
                """
                SELECT member_id FROM bookings
                WHERE class_id = %s AND status = 'booked'
                ORDER BY created_seq ASC
                """,
                (class_id,),
            )
            booked_members = [r["member_id"] for r in cur.fetchall()]

            cur.execute(
                """
                SELECT booking_id, member_id FROM bookings
                WHERE class_id = %s AND status = 'waitlisted'
                ORDER BY created_seq ASC
                """,
                (class_id,),
            )
            waitlist_rows = cur.fetchall()
            waitlist = [
                {"booking_id": r["booking_id"], "member_id": r["member_id"], "position": idx + 1}
                for idx, r in enumerate(waitlist_rows)
            ]

            return {
                "id": cls_row["id"],
                "name": cls_row["name"],
                "capacity": cls_row["capacity"],
                "booked_count": len(booked_members),
                "booked_member_ids": booked_members,
                "waitlist": waitlist,
            }


@app.get("/bookings/{booking_id}")
def get_booking(booking_id: str):
    with pool.connection() as conn:
        with conn.cursor(row_factory=dict_row) as cur:
            cur.execute(
                """
                SELECT booking_id, class_id, member_id, status, created_seq
                FROM bookings
                WHERE booking_id = %s
                """,
                (booking_id,),
            )
            bk = cur.fetchone()
            if not bk:
                raise APIError(404, "booking_not_found", f"Booking {booking_id} does not exist")

            waitlist_pos: Optional[int] = None
            if bk["status"] == "waitlisted":
                cur.execute(
                    """
                    SELECT COUNT(*) AS pos FROM bookings
                    WHERE class_id = %s AND status = 'waitlisted' AND created_seq <= %s
                    """,
                    (bk["class_id"], bk["created_seq"]),
                )
                waitlist_pos = cur.fetchone()["pos"]

            return {
                "booking_id": bk["booking_id"],
                "class_id": bk["class_id"],
                "member_id": bk["member_id"],
                "status": bk["status"],
                "waitlist_position": waitlist_pos,
            }