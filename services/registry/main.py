"""Node Registry: the list of storage nodes, and who is UP or DOWN."""
import os
import threading
import time
from datetime import datetime, timedelta

from common import AppError, Base, Session, call_json, internal_only, log, make_app, ok, utcnow
from fastapi import Depends
from prometheus_client import Gauge
from pydantic import BaseModel
from sqlalchemy import BigInteger, String, func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Mapped, mapped_column

REPLICATION_URL = os.getenv("REPLICATION_URL", "http://replication:8000")
HEARTBEAT_TIMEOUT = float(os.getenv("HEARTBEAT_TIMEOUT_SECONDS", "15"))
CHECK_INTERVAL = float(os.getenv("CHECK_INTERVAL_SECONDS", "3"))


class Node(Base):
    __tablename__ = "nodes"
    id: Mapped[str] = mapped_column(String(100), primary_key=True)
    name: Mapped[str] = mapped_column(String(100))
    base_url: Mapped[str] = mapped_column(String(255))
    last_seen: Mapped[datetime]
    status: Mapped[str] = mapped_column(String(10), index=True)
    used_bytes: Mapped[int] = mapped_column(BigInteger, default=0)


class RegisterIn(BaseModel):
    name: str
    base_url: str
    used_bytes: int = 0


class HeartbeatIn(BaseModel):
    used_bytes: int = 0


NODES = Gauge("storage_nodes", "Storage nodes by status", ["status"])


def count_nodes(status):
    with Session() as db:
        return db.scalar(select(func.count()).where(Node.status == status))


def detect_failures():
    """UP -> DOWN when the last heartbeat is too old.

    Both replicas of this service run this. The conditional UPDATE succeeds in only
    one of them, so the Replication Service gets one event per failure.
    """
    cutoff = utcnow() - timedelta(seconds=HEARTBEAT_TIMEOUT)
    stale = (Node.status == "UP", Node.last_seen < cutoff)
    with Session() as db:
        for node_id in db.scalars(select(Node.id).where(*stale)).all():
            changed = db.execute(
                update(Node).where(Node.id == node_id, *stale).values(status="DOWN")
            )
            db.commit()
            if changed.rowcount != 1:
                continue
            log("node DOWN", "WARN", node_id=node_id)
            try:
                body = {"node_id": node_id}
                call_json("POST", f"{REPLICATION_URL}/replication/node-down", json=body)
            except AppError as exc:
                # Not lost: the Replication Service also scans periodically.
                log("node-down event failed", "ERROR", node_id=node_id, error=exc.message)


def detector_loop():
    while True:
        try:
            detect_failures()
        except Exception as exc:
            log("failure detector error", "ERROR", error=repr(exc))
        time.sleep(CHECK_INTERVAL)


def start():
    for status in ("UP", "DOWN"):
        NODES.labels(status).set_function(lambda s=status: count_nodes(s))
    threading.Thread(target=detector_loop, daemon=True).start()


app = make_app("Node Registry Service", start)


@app.post("/nodes/register", dependencies=[Depends(internal_only)])
def register(body: RegisterIn):
    values = {
        "base_url": body.base_url,
        "used_bytes": body.used_bytes,
        "last_seen": utcnow(),
        "status": "UP",
    }
    with Session() as db:
        if db.get(Node, body.name) is None:
            db.add(Node(id=body.name, name=body.name, **values))
            try:
                db.commit()
            except IntegrityError:
                db.rollback()
        db.execute(update(Node).where(Node.id == body.name).values(**values))
        db.commit()
    log("node registered", node_id=body.name)
    return ok({"node_id": body.name, "status": "UP"})


@app.post("/nodes/{node_id}/heartbeat", dependencies=[Depends(internal_only)])
def heartbeat(node_id: str, body: HeartbeatIn):
    with Session() as db:
        result = db.execute(
            update(Node)
            .where(Node.id == node_id)
            .values(last_seen=utcnow(), status="UP", used_bytes=body.used_bytes)
        )
        db.commit()
        if result.rowcount == 0:
            raise AppError(404, "NODE_NOT_FOUND", "Register first")
    return ok({"node_id": node_id, "status": "UP"})


@app.get("/nodes")
def list_nodes(status: str | None = None):
    query = select(Node).order_by(Node.id)
    if status:
        query = query.where(Node.status == status.upper())
    with Session() as db:
        nodes = [
            {
                "id": n.id,
                "name": n.name,
                "base_url": n.base_url,
                "status": n.status,
                "used_bytes": n.used_bytes,
                "last_seen": n.last_seen.isoformat() + "Z",
            }
            for n in db.scalars(query)
        ]
    return ok({"nodes": nodes})
