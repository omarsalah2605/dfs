"""Replication Service: decides where chunks go and repairs missing copies."""
import hashlib
import os
import threading
from datetime import datetime, timedelta

from common import AppError, Base, Session, call, call_json, internal_only, log, make_app, ok, utcnow
from fastapi import Depends
from prometheus_client import Counter, Gauge
from pydantic import BaseModel
from sqlalchemy import Index, String, func, select, text, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Mapped, mapped_column

METADATA_URL = os.getenv("METADATA_URL", "http://metadata:8000")
REGISTRY_URL = os.getenv("REGISTRY_URL", "http://registry:8000")
DEFAULT_FACTOR = int(os.getenv("REPLICATION_FACTOR", "2"))
SCAN_SECONDS = float(os.getenv("SCAN_INTERVAL_SECONDS", "15"))
MAX_ATTEMPTS = int(os.getenv("MAX_ATTEMPTS", "5"))
STUCK_SECONDS = 120
ACTIVE = "status IN ('PENDING', 'RUNNING')"


class Policy(Base):
    __tablename__ = "replication_policies"
    id: Mapped[int] = mapped_column(primary_key=True)
    default_factor: Mapped[int]


class Task(Base):
    __tablename__ = "replication_tasks"
    # One active task per chunk: two replicas of this service cannot repair it twice.
    __table_args__ = (
        Index(
            "uq_active_task_per_chunk",
            "chunk_id",
            unique=True,
            postgresql_where=text(ACTIVE),
            sqlite_where=text(ACTIVE),
        ),
    )
    id: Mapped[int] = mapped_column(primary_key=True)
    chunk_id: Mapped[int]
    source_node: Mapped[str] = mapped_column(String(100))
    target_node: Mapped[str] = mapped_column(String(100))
    status: Mapped[str] = mapped_column(String(10), default="PENDING", index=True)
    attempts: Mapped[int] = mapped_column(default=0)
    created_at: Mapped[datetime] = mapped_column(default=utcnow)
    updated_at: Mapped[datetime] = mapped_column(default=utcnow, onupdate=utcnow)


class PlanIn(BaseModel):
    chunk_id: int
    size: int


class NodeDownIn(BaseModel):
    node_id: str


TASK_RESULTS = Counter("replication_tasks_finished_total", "Finished tasks", ["status"])
UNDER_REPLICATED = Gauge("under_replicated_chunks", "Chunks below the factor, last scan")
wake = threading.Event()


def factor():
    with Session() as db:
        policy = db.get(Policy, 1)
        return policy.default_factor if policy else DEFAULT_FACTOR


def up_nodes():
    nodes = call_json("GET", f"{REGISTRY_URL}/nodes", params={"status": "UP"})["nodes"]
    return {n["id"]: n["base_url"] for n in nodes}


def ring(chunk_id, node_ids):
    """Nodes in placement order. Starting at chunk_id % n spreads chunks evenly."""
    ordered = sorted(node_ids)
    start = chunk_id % len(ordered) if ordered else 0
    return ordered[start:] + ordered[:start]


def choose_repair(chunk_id, holders, nodes, wanted):
    """Return (source, target) for one missing copy, or None if nothing can be done."""
    live = [n for n in holders if n in nodes]
    free = [n for n in ring(chunk_id, nodes) if n not in holders]
    if not live or not free or len(live) >= wanted:
        return None
    return live[0], free[0]


def scan(node_id=None):
    """Create a task for every chunk with too few live copies. Returns how many."""
    nodes, wanted = up_nodes(), factor()
    params = {"node_id": node_id} if node_id else {}
    chunks = call_json("GET", f"{METADATA_URL}/chunks", params=params, timeout=30)["chunks"]
    created = short = 0
    for chunk in chunks:
        if sum(n in nodes for n in chunk["nodes"]) < wanted:
            short += 1
        repair = choose_repair(chunk["chunk_id"], chunk["nodes"], nodes, wanted)
        if not repair:
            continue
        with Session() as db:
            db.add(Task(chunk_id=chunk["chunk_id"], source_node=repair[0], target_node=repair[1]))
            try:
                db.commit()
                created += 1
            except IntegrityError:
                db.rollback()  # this chunk already has an active task
    if not node_id:
        UNDER_REPLICATED.set(short)
    if created:
        log("repair tasks created", "WARN", count=created, node_id=node_id)
    return created


def copy_chunk(task):
    """Copy one chunk to a healthy node. Safe to repeat."""
    nodes, wanted = up_nodes(), factor()
    url = f"{METADATA_URL}/chunks/{task.chunk_id}/replicas"
    replicas = call_json("GET", url)
    repair = choose_repair(task.chunk_id, replicas["nodes"], nodes, wanted)
    live = [n for n in replicas["nodes"] if n in nodes]
    if repair is None:
        if len(live) >= wanted:
            return  # the node came back, nothing to do
        raise AppError(503, "NO_NODE", "No surviving replica or no free node")
    target = repair[1]
    for source in live:
        try:
            data = call("GET", f"{nodes[source]}/objects/{task.chunk_id}").content
        except AppError as exc:
            log("repair read failed", "WARN", source=source, error=exc.message)
            continue
        if hashlib.sha256(data).hexdigest() == replicas["hash"]:
            break
    else:
        raise AppError(503, "NO_GOOD_SOURCE", "No replica returned valid bytes")
    object_url = f"{nodes[target]}/objects/{task.chunk_id}"
    call("PUT", object_url, content=data)
    try:
        call_json("PUT", url, json={"node_ids": [*live, target]})
    except AppError as exc:
        if exc.code == "CHUNK_NOT_FOUND":
            call("DELETE", object_url)  # the file was deleted while we copied
        raise
    task.source_node, task.target_node = source, target


def run_tasks():
    with Session() as db:
        # A pod that died mid-copy leaves RUNNING behind; give the task back.
        limit = utcnow() - timedelta(seconds=STUCK_SECONDS)
        db.execute(
            update(Task)
            .where(Task.status == "RUNNING", Task.updated_at < limit)
            .values(status="PENDING")
        )
        db.commit()
        pending = select(Task.id).where(Task.status == "PENDING").order_by(Task.id)
        for task_id in db.scalars(pending).all():
            claimed = db.execute(
                update(Task)
                .where(Task.id == task_id, Task.status == "PENDING")
                .values(status="RUNNING", attempts=Task.attempts + 1)
            )
            db.commit()
            if claimed.rowcount != 1:
                continue  # the other replica took it
            task = db.get(Task, task_id, populate_existing=True)
            try:
                copy_chunk(task)
                task.status = "DONE"
            except AppError as exc:
                if exc.code == "CHUNK_NOT_FOUND" or task.attempts >= MAX_ATTEMPTS:
                    task.status = "FAILED"
                else:
                    task.status = "PENDING"
                log("repair failed", "WARN", task_id=task.id, attempt=task.attempts, error=exc.message)
            if task.status != "PENDING":
                TASK_RESULTS.labels(task.status).inc()
            log("repair task", task_id=task.id, chunk_id=task.chunk_id, status=task.status)
            db.commit()


def worker_loop():
    while True:
        wake.wait(SCAN_SECONDS)
        wake.clear()
        try:
            run_tasks()
            # The periodic scan catches events that were lost and tasks that gave up.
            if scan():
                run_tasks()
        except Exception as exc:
            log("worker error", "ERROR", error=repr(exc))


def start():
    with Session() as db:
        if not db.get(Policy, 1):
            db.add(Policy(id=1, default_factor=DEFAULT_FACTOR))
            try:
                db.commit()
            except IntegrityError:
                db.rollback()
    threading.Thread(target=worker_loop, daemon=True).start()


app = make_app("Replication Service", start)
INTERNAL = [Depends(internal_only)]


@app.post("/replication/plan", dependencies=INTERNAL)
def plan(body: PlanIn):
    nodes = up_nodes()
    if not nodes:
        raise AppError(503, "NO_STORAGE_NODES", "No storage node is UP")
    return ok(
        {"chunk_id": body.chunk_id, "target_nodes": ring(body.chunk_id, nodes)[: factor()]}
    )


@app.post("/replication/node-down", status_code=202, dependencies=INTERNAL)
def node_down(body: NodeDownIn):
    created = scan(body.node_id)
    wake.set()  # the background worker copies the chunks now
    return ok({"node_id": body.node_id, "tasks_created": created}, 202)


@app.get("/replication/tasks")
def list_tasks(status: str | None = None, limit: int = 100):
    query = select(Task).order_by(Task.id.desc()).limit(min(limit, 1000))
    if status:
        query = query.where(Task.status == status.upper())
    with Session() as db:
        counts = dict(db.execute(select(Task.status, func.count()).group_by(Task.status)).all())
        tasks = [
            {
                "id": t.id,
                "chunk_id": t.chunk_id,
                "source_node": t.source_node,
                "target_node": t.target_node,
                "status": t.status,
                "attempts": t.attempts,
                "created_at": t.created_at.isoformat() + "Z",
            }
            for t in db.scalars(query)
        ]
    return ok({"counts": counts, "tasks": tasks})


@app.post("/integrity/check", dependencies=INTERNAL)
def integrity_check():
    """Read every replica, drop missing or corrupted ones, then repair."""
    nodes = up_nodes()
    chunks = call_json("GET", f"{METADATA_URL}/chunks", timeout=30)["chunks"]
    bad, lost = [], []
    for chunk in chunks:
        broken = []
        for node_id in (n for n in chunk["nodes"] if n in nodes):
            try:
                url = f"{nodes[node_id]}/objects/{chunk['chunk_id']}"
                data = call("GET", url).content
                if hashlib.sha256(data).hexdigest() != chunk["hash"]:
                    broken.append(node_id)
            except AppError as exc:
                # A slow or failing node is not proof that the chunk is bad.
                if exc.code in ("CHUNK_NOT_FOUND", "CHUNK_CORRUPTED"):
                    broken.append(node_id)
        if not broken:
            continue
        bad += [{"chunk_id": chunk["chunk_id"], "node_id": n} for n in broken]
        good = [n for n in chunk["nodes"] if n not in broken]
        if good:
            url = f"{METADATA_URL}/chunks/{chunk['chunk_id']}/replicas"
            call_json("PUT", url, json={"node_ids": good})
        else:
            lost.append(chunk["chunk_id"])
    created = scan()
    wake.set()
    return ok(
        {
            "chunks_checked": len(chunks),
            "bad_replicas": bad,
            "lost_chunks": lost,
            "tasks_created": created,
        }
    )
