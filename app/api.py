import json
import os
import uuid

import psycopg
from fastapi import FastAPI, Header, HTTPException
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool
from pydantic import BaseModel

primary = ConnectionPool(os.environ["PRIMARY_URL"], kwargs={"row_factory": dict_row}, open=True)
replica = ConnectionPool(os.environ["REPLICA_URL"], kwargs={"row_factory": dict_row}, open=True)
app = FastAPI(title="Clinic Appointments")


class AppointmentIn(BaseModel):
    doctor_id: int
    slot_no: int
    patient: str


def read(sql, params=()):
    try:
        with replica.connection(timeout=2) as conn:
            return conn.execute(sql, params).fetchall()
    except psycopg.OperationalError:
        with primary.connection() as conn:
            return conn.execute(sql, params).fetchall()


def emit(conn, kind, appointment_id, doctor_id, slot_no, fee):
    payload = {
        "message_id": str(uuid.uuid4()),
        "type": kind,
        "appointment_id": str(appointment_id),
        "doctor_id": doctor_id,
        "slot_no": slot_no,
        "fee": fee,
        "currency": "KZT",
    }
    conn.execute("INSERT INTO outbox (doctor_id, payload) VALUES (%s, %s)", (doctor_id, json.dumps(payload)))


@app.get("/doctors")
def doctors(city: str | None = None):
    query = json.dumps({"city": city} if city else {})
    return read("SELECT * FROM doctors WHERE metadata @> %s::jsonb ORDER BY id", (query,))


@app.get("/doctors/{doctor_id}/slots")
def slots(doctor_id: int):
    return read("SELECT slot_no, starts_at, fee, status FROM slots WHERE doctor_id = %s ORDER BY slot_no", (doctor_id,))


@app.post("/appointments")
def book(body: AppointmentIn, idempotency_key: str = Header()):
    find = "SELECT id, slot_no, patient, status FROM appointments WHERE doctor_id = %s AND idempotency_key = %s"
    try:
        with primary.connection() as conn:
            old = conn.execute(find, (body.doctor_id, idempotency_key)).fetchone()
            if old:
                return old
            slot = conn.execute(
                "UPDATE slots SET status = 'booked' WHERE doctor_id = %s AND slot_no = %s AND status = 'free' RETURNING fee",
                (body.doctor_id, body.slot_no),
            ).fetchone()
            if not slot:
                old = conn.execute(find, (body.doctor_id, idempotency_key)).fetchone()
                if old:
                    return old
                raise HTTPException(409, "Slot is not available")
            appointment = conn.execute(
                "INSERT INTO appointments (doctor_id, slot_no, patient, idempotency_key) VALUES (%s, %s, %s, %s) RETURNING id, slot_no, patient, status",
                (body.doctor_id, body.slot_no, body.patient, idempotency_key),
            ).fetchone()
            emit(conn, "booked", appointment["id"], body.doctor_id, body.slot_no, slot["fee"])
            return appointment
    except psycopg.errors.UniqueViolation:
        raise HTTPException(409, "Idempotency key already used")


@app.delete("/appointments/{doctor_id}/{appointment_id}")
def cancel(doctor_id: int, appointment_id: uuid.UUID):
    with primary.connection() as conn:
        row = conn.execute(
            "UPDATE appointments SET status = 'cancelled' WHERE doctor_id = %s AND id = %s AND status = 'active' RETURNING slot_no",
            (doctor_id, appointment_id),
        ).fetchone()
        if not row:
            raise HTTPException(404, "Active appointment not found")
        slot = conn.execute(
            "UPDATE slots SET status = 'free' WHERE doctor_id = %s AND slot_no = %s RETURNING fee",
            (doctor_id, row["slot_no"]),
        ).fetchone()
        emit(conn, "cancelled", appointment_id, doctor_id, row["slot_no"], slot["fee"])
    return {"status": "cancelled"}


@app.get("/stats/{doctor_id}")
def stats(doctor_id: int):
    rows = read("SELECT sold, revenue FROM doctor_stats WHERE doctor_id = %s", (doctor_id,))
    return rows[0] if rows else {"sold": 0, "revenue": 0}


@app.get("/admin/replication")
def replication():
    with primary.connection() as conn:
        return conn.execute(
            "SELECT application_name, state, sync_state, pg_wal_lsn_diff(sent_lsn, replay_lsn)::bigint AS lag_bytes FROM pg_stat_replication"
        ).fetchall()


@app.get("/admin/partitions")
def partitions():
    return read("SELECT tableoid::regclass::text AS partition, doctor_id, count(*) FROM appointments GROUP BY 1, 2 ORDER BY 1")
