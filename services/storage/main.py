"""Storage Node: keeps chunk bytes on its own volume. Runs as 3 instances."""
import hashlib
import os
import random
import threading
import time
import uuid
from pathlib import Path

from common import AppError, Base, Session, call_json, internal_only, log, make_app, ok
from fastapi import Depends, Request, Response
from prometheus_client import Gauge
from pydantic import BaseModel, Field
from sqlalchemy import String, delete, func, select
from sqlalchemy.orm import Mapped, mapped_column

NODE_ID = os.getenv("NODE_ID", "storage-0")
BASE_URL = os.getenv("BASE_URL", f"http://{NODE_ID}.storage:8000")
REGISTRY_URL = os.getenv("REGISTRY_URL", "http://registry:8000")
HEARTBEAT_SECONDS = float(os.getenv("HEARTBEAT_SECONDS", "5"))
DATA_DIR = Path(os.getenv("DATA_DIR", "./data"))


class StoredObject(Base):
    __tablename__ = "objects"
    chunk_id: Mapped[int] = mapped_column(primary_key=True, autoincrement=False)
    path: Mapped[str] = mapped_column(String(500))
    size: Mapped[int]
    hash: Mapped[str] = mapped_column(String(64))


class ChaosRule(Base):
    __tablename__ = "chaos_rules"
    id: Mapped[int] = mapped_column(primary_key=True)
    type: Mapped[str] = mapped_column(String(20), unique=True)
    value: Mapped[float]
    enabled: Mapped[bool] = mapped_column(default=True)


class LatencyIn(BaseModel):
    ms: int = Field(ge=0, le=60000)


class ErrorRateIn(BaseModel):
    rate: float = Field(ge=0, le=1)


def used_bytes():
    with Session() as db:
        return db.scalar(select(func.coalesce(func.sum(StoredObject.size), 0)))


def count_objects():
    with Session() as db:
        return db.scalar(select(func.count()).select_from(StoredObject))


def heartbeat_loop():
    registered = False
    while True:
        try:
            body = {"used_bytes": used_bytes()}
            if registered:
                call_json("POST", f"{REGISTRY_URL}/nodes/{NODE_ID}/heartbeat", json=body)
            else:
                body |= {"name": NODE_ID, "base_url": BASE_URL}
                call_json("POST", f"{REGISTRY_URL}/nodes/register", json=body)
                registered = True
        except AppError as exc:
            registered = registered and exc.code != "NODE_NOT_FOUND"
            log("heartbeat failed", "WARN", error=exc.message)
        except Exception as exc:
            log("heartbeat error", "ERROR", error=repr(exc))
        time.sleep(HEARTBEAT_SECONDS)


def start():
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    Gauge("storage_used_bytes", "Bytes stored on this node").set_function(used_bytes)
    Gauge("storage_objects", "Chunks stored on this node").set_function(count_objects)
    threading.Thread(target=heartbeat_loop, daemon=True).start()


def chaos():
    """Runs before every /objects request and applies the active chaos rules."""
    with Session() as db:
        active = select(ChaosRule).where(ChaosRule.enabled.is_(True))
        rules = {r.type: r.value for r in db.scalars(active)}
    if rules.get("latency"):
        time.sleep(rules["latency"] / 1000)
    if random.random() < rules.get("error_rate", 0):
        raise AppError(500, "CHAOS_ERROR", "Injected failure")


app = make_app("Storage Node Service", start)
OBJECT_DEPS = [Depends(internal_only), Depends(chaos)]
INTERNAL = [Depends(internal_only)]


async def read_body(request: Request):
    return await request.body()


@app.put("/objects/{chunk_id}", status_code=201, dependencies=OBJECT_DEPS)
def put_object(chunk_id: int, data: bytes = Depends(read_body)):
    digest = hashlib.sha256(data).hexdigest()
    path = DATA_DIR / f"{chunk_id}.chunk"
    # Write beside the target, then rename: a crash never leaves half a chunk.
    temporary = DATA_DIR / f"{chunk_id}.{uuid.uuid4().hex}.tmp"
    temporary.write_bytes(data)
    temporary.replace(path)
    with Session() as db:
        db.merge(
            StoredObject(chunk_id=chunk_id, path=str(path), size=len(data), hash=digest)
        )
        db.commit()
    return ok({"chunk_id": chunk_id, "size": len(data), "hash": digest}, 201)


@app.get("/objects/{chunk_id}", dependencies=OBJECT_DEPS)
def get_object(chunk_id: int):
    with Session() as db:
        row = db.get(StoredObject, chunk_id)
    if not row or not Path(row.path).exists():
        raise AppError(404, "CHUNK_NOT_FOUND", f"Chunk {chunk_id} is not on {NODE_ID}")
    data = Path(row.path).read_bytes()
    if hashlib.sha256(data).hexdigest() != row.hash:
        raise AppError(409, "CHUNK_CORRUPTED", f"Chunk {chunk_id} failed its hash check")
    headers = {"X-Chunk-Hash": row.hash}
    return Response(data, media_type="application/octet-stream", headers=headers)


@app.delete("/objects/{chunk_id}", dependencies=OBJECT_DEPS)
def delete_object(chunk_id: int):
    with Session() as db:
        row = db.get(StoredObject, chunk_id)
        if row:
            Path(row.path).unlink(missing_ok=True)
            db.delete(row)
            db.commit()
    return ok({"chunk_id": chunk_id, "deleted": row is not None})


def set_rule(kind, value):
    with Session() as db:
        rule = db.scalar(select(ChaosRule).where(ChaosRule.type == kind))
        rule = rule or ChaosRule(type=kind)
        rule.value, rule.enabled = value, True
        db.add(rule)
        db.commit()
    log("chaos rule set", "WARN", type=kind, value=value)
    return ok({"node_id": NODE_ID, "type": kind, "value": value})


@app.post("/chaos/latency", dependencies=INTERNAL)
def chaos_latency(body: LatencyIn):
    return set_rule("latency", body.ms)


@app.post("/chaos/error-rate", dependencies=INTERNAL)
def chaos_error_rate(body: ErrorRateIn):
    return set_rule("error_rate", body.rate)


@app.delete("/chaos", dependencies=INTERNAL)
def chaos_clear():
    with Session() as db:
        db.execute(delete(ChaosRule))
        db.commit()
    log("chaos cleared")
    return ok({"node_id": NODE_ID, "cleared": True})
