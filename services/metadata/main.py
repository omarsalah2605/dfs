"""Metadata Service: entry point for files. Splits, places, records, reassembles."""
import hashlib
import os
import tempfile
from datetime import datetime

from common import AppError, Base, Session, call, call_json, internal_only, log, make_app, ok, utcnow
from fastapi import Depends, File, Header, UploadFile
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field
from sqlalchemy import BigInteger, ForeignKey, String, UniqueConstraint, delete, select
from sqlalchemy.orm import Mapped, mapped_column
from starlette.background import BackgroundTask

AUTH_URL = os.getenv("AUTH_URL", "http://auth:8000")
REGISTRY_URL = os.getenv("REGISTRY_URL", "http://registry:8000")
REPLICATION_URL = os.getenv("REPLICATION_URL", "http://replication:8000")
CHUNK_SIZE = int(os.getenv("CHUNK_SIZE_BYTES", str(1024 * 1024)))


class StoredFile(Base):
    __tablename__ = "files"
    id: Mapped[int] = mapped_column(primary_key=True)
    owner_id: Mapped[int] = mapped_column(index=True)
    filename: Mapped[str] = mapped_column(String(255))
    size: Mapped[int] = mapped_column(BigInteger, default=0)
    status: Mapped[str] = mapped_column(String(20), default="UPLOADING")
    created_at: Mapped[datetime] = mapped_column(default=utcnow)


class Chunk(Base):
    __tablename__ = "chunks"
    __table_args__ = (UniqueConstraint("file_id", "chunk_no"),)
    id: Mapped[int] = mapped_column(primary_key=True)
    file_id: Mapped[int] = mapped_column(ForeignKey("files.id"))
    chunk_no: Mapped[int]
    hash: Mapped[str] = mapped_column(String(64))
    size: Mapped[int]


class ChunkLocation(Base):
    __tablename__ = "chunk_locations"
    __table_args__ = (UniqueConstraint("chunk_id", "node_id"),)
    id: Mapped[int] = mapped_column(primary_key=True)
    chunk_id: Mapped[int] = mapped_column(ForeignKey("chunks.id"))
    node_id: Mapped[str] = mapped_column(String(100), index=True)


class ReplicasIn(BaseModel):
    node_ids: list[str] = Field(min_length=1)


app = make_app("Metadata Service")


def current_user(authorization: str = Header(default="")):
    """Ask the Auth Service who is calling."""
    headers = {"Authorization": authorization}
    return call_json("GET", f"{AUTH_URL}/auth/verify", headers=headers)


def up_nodes():
    nodes = call_json("GET", f"{REGISTRY_URL}/nodes", params={"status": "UP"})["nodes"]
    return {n["id"]: n["base_url"] for n in nodes}


def get_file(db, file_id, user):
    row = db.get(StoredFile, file_id)
    if not row or (row.owner_id != user["user_id"] and user["role"] != "admin"):
        raise AppError(404, "FILE_NOT_FOUND", f"File {file_id} not found")
    return row


def file_json(row):
    return {
        "file_id": row.id,
        "filename": row.filename,
        "size": row.size,
        "status": row.status,
        "created_at": row.created_at.isoformat() + "Z",
    }


def locations(db, chunk_id):
    query = select(ChunkLocation.node_id).where(ChunkLocation.chunk_id == chunk_id)
    return sorted(db.scalars(query))


def delete_objects(placed):
    """Best effort: remove chunk bytes from the nodes that can be reached."""
    nodes = up_nodes()
    for chunk_id, node_ids in placed:
        for node_id in node_ids:
            if node_id in nodes:
                try:
                    call("DELETE", f"{nodes[node_id]}/objects/{chunk_id}")
                except AppError as exc:
                    log("object delete failed", "WARN", chunk_id=chunk_id, error=exc.message)


def store_chunk(chunk_id, data, digest):
    """Ask where the chunk goes, write it there, return the nodes that hold it."""
    body = {"chunk_id": chunk_id, "size": len(data)}
    targets = call_json("POST", f"{REPLICATION_URL}/replication/plan", json=body)["target_nodes"]
    nodes = up_nodes()
    stored = []
    for node_id in targets:
        if node_id not in nodes:
            continue
        try:
            saved = call_json("PUT", f"{nodes[node_id]}/objects/{chunk_id}", content=data)
            if saved["hash"] == digest:
                stored.append(node_id)
        except AppError as exc:
            log("replica write failed", "WARN", chunk_id=chunk_id, node_id=node_id, error=exc.message)
    if not stored:
        raise AppError(503, "STORAGE_UNAVAILABLE", "No storage node accepted the chunk")
    return stored


@app.post("/files", status_code=201)
def upload(file: UploadFile = File(), user: dict = Depends(current_user)):
    data = file.file.read(CHUNK_SIZE)
    if not data:
        raise AppError(400, "EMPTY_FILE", "The file is empty")
    placed = []
    with Session() as db:
        row = StoredFile(owner_id=user["user_id"], filename=(file.filename or "file")[:255])
        db.add(row)
        db.commit()
        try:
            while data:
                digest = hashlib.sha256(data).hexdigest()
                chunk = Chunk(file_id=row.id, chunk_no=len(placed), hash=digest, size=len(data))
                db.add(chunk)
                db.commit()
                stored = store_chunk(chunk.id, data, digest)
                placed.append((chunk.id, stored))
                db.add_all(ChunkLocation(chunk_id=chunk.id, node_id=n) for n in stored)
                row.size += len(data)
                db.commit()
                data = file.file.read(CHUNK_SIZE)
            row.status = "AVAILABLE"
            db.commit()
        except Exception:
            db.rollback()
            row.status = "FAILED"
            db.commit()
            try:
                delete_objects(placed)
            except AppError as exc:
                log("upload cleanup failed", "WARN", file_id=row.id, error=exc.message)
            raise
        # Fewer copies than planned is fine: the Replication Service adds the rest.
        factor = min(len(nodes) for _, nodes in placed)
        return ok(
            {
                "file_id": row.id,
                "chunks": len(placed),
                "replication_factor": factor,
                "status": row.status,
            },
            201,
        )


@app.get("/files")
def list_files(user: dict = Depends(current_user)):
    query = select(StoredFile).order_by(StoredFile.id)
    if user["role"] != "admin":
        query = query.where(StoredFile.owner_id == user["user_id"])
    with Session() as db:
        return ok({"files": [file_json(row) for row in db.scalars(query)]})


@app.get("/files/{file_id}")
def file_details(file_id: int, user: dict = Depends(current_user)):
    with Session() as db:
        row = get_file(db, file_id, user)
        query = select(Chunk).where(Chunk.file_id == file_id).order_by(Chunk.chunk_no)
        chunks = [
            {
                "chunk_id": c.id,
                "chunk_no": c.chunk_no,
                "size": c.size,
                "hash": c.hash,
                "nodes": locations(db, c.id),
            }
            for c in db.scalars(query)
        ]
        return ok({**file_json(row), "chunks": chunks})


def read_chunk(chunk, node_ids, nodes):
    """Try each replica until one returns bytes with the right hash."""
    for node_id in node_ids:
        if node_id not in nodes:
            continue
        try:
            data = call("GET", f"{nodes[node_id]}/objects/{chunk.id}").content
        except AppError as exc:
            log("replica read failed", "WARN", chunk_id=chunk.id, node_id=node_id, error=exc.message)
            continue
        if hashlib.sha256(data).hexdigest() == chunk.hash:
            return data
    raise AppError(503, "CHUNK_UNAVAILABLE", f"No healthy replica of chunk {chunk.id}")


@app.get("/files/{file_id}/download")
def download(file_id: int, user: dict = Depends(current_user)):
    with Session() as db:
        row = get_file(db, file_id, user)
        if row.status != "AVAILABLE":
            raise AppError(409, "FILE_NOT_AVAILABLE", f"File status is {row.status}")
        query = select(Chunk).where(Chunk.file_id == file_id).order_by(Chunk.chunk_no)
        chunks = [(c, locations(db, c.id)) for c in db.scalars(query)]
    nodes = up_nodes()
    # Reassemble on disk first, so a missing chunk is a clean 503, not a cut-off file.
    handle, path = tempfile.mkstemp()
    try:
        with os.fdopen(handle, "wb") as out:
            for chunk, node_ids in chunks:
                out.write(read_chunk(chunk, node_ids, nodes))
    except Exception:
        os.unlink(path)
        raise
    return FileResponse(
        path,
        filename=row.filename,
        media_type="application/octet-stream",
        background=BackgroundTask(os.unlink, path),
    )


@app.delete("/files/{file_id}")
def delete_file(file_id: int, user: dict = Depends(current_user)):
    with Session() as db:
        row = get_file(db, file_id, user)
        ids = list(db.scalars(select(Chunk.id).where(Chunk.file_id == file_id)))
        placed = [(chunk_id, locations(db, chunk_id)) for chunk_id in ids]
        delete_objects(placed)
        db.execute(delete(ChunkLocation).where(ChunkLocation.chunk_id.in_(ids)))
        db.execute(delete(Chunk).where(Chunk.file_id == file_id))
        db.delete(row)
        db.commit()
    return ok({"file_id": file_id, "deleted": True})


@app.get("/chunks", dependencies=[Depends(internal_only)])
def list_chunks(node_id: str | None = None):
    """Extra endpoint: lets the Replication Service find the chunks a node held."""
    query = (
        select(Chunk.id, Chunk.hash, ChunkLocation.node_id)
        .join(StoredFile, StoredFile.id == Chunk.file_id)
        .join(ChunkLocation, ChunkLocation.chunk_id == Chunk.id)
        .where(StoredFile.status == "AVAILABLE")
        .order_by(Chunk.id)
    )
    if node_id:
        held = select(ChunkLocation.chunk_id).where(ChunkLocation.node_id == node_id)
        query = query.where(Chunk.id.in_(held))
    chunks = {}
    with Session() as db:
        for chunk_id, digest, node in db.execute(query):
            chunk = chunks.setdefault(chunk_id, {"chunk_id": chunk_id, "hash": digest, "nodes": []})
            chunk["nodes"].append(node)
    return ok({"chunks": list(chunks.values())})


@app.get("/chunks/{chunk_id}/replicas")
def get_replicas(chunk_id: int):
    with Session() as db:
        chunk = db.get(Chunk, chunk_id)
        if not chunk:
            raise AppError(404, "CHUNK_NOT_FOUND", f"Chunk {chunk_id} not found")
        return ok({"chunk_id": chunk_id, "hash": chunk.hash, "nodes": locations(db, chunk_id)})


@app.put("/chunks/{chunk_id}/replicas", dependencies=[Depends(internal_only)])
def put_replicas(chunk_id: int, body: ReplicasIn):
    """Replace the full list of nodes that hold this chunk."""
    with Session() as db:
        if not db.get(Chunk, chunk_id, with_for_update=True):
            raise AppError(404, "CHUNK_NOT_FOUND", f"Chunk {chunk_id} not found")
        db.execute(delete(ChunkLocation).where(ChunkLocation.chunk_id == chunk_id))
        db.add_all(ChunkLocation(chunk_id=chunk_id, node_id=n) for n in set(body.node_ids))
        db.commit()
        return ok({"chunk_id": chunk_id, "nodes": locations(db, chunk_id)})
