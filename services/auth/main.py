"""Auth Service: registration, login, token refresh and token verification."""
import hashlib
import hmac
import os
import secrets
from datetime import datetime, timedelta, timezone

import jwt
from common import AppError, Base, Session, make_app, ok, utcnow
from fastapi import Header
from pydantic import BaseModel, Field
from sqlalchemy import ForeignKey, String, delete, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Mapped, mapped_column

JWT_SECRET = os.getenv("JWT_SECRET", "dev-only-secret-that-is-32-bytes-long")
ACCESS_MINUTES = int(os.getenv("ACCESS_TOKEN_MINUTES", "60"))
REFRESH_DAYS = int(os.getenv("REFRESH_TOKEN_DAYS", "7"))


class User(Base):
    __tablename__ = "users"
    id: Mapped[int] = mapped_column(primary_key=True)
    name: Mapped[str] = mapped_column(String(100))
    email: Mapped[str] = mapped_column(String(255), unique=True)
    password_hash: Mapped[str] = mapped_column(String(255))
    role: Mapped[str] = mapped_column(String(10), default="user")
    created_at: Mapped[datetime] = mapped_column(default=utcnow)


class RefreshToken(Base):
    __tablename__ = "refresh_tokens"
    id: Mapped[int] = mapped_column(primary_key=True)
    user_id: Mapped[int] = mapped_column(ForeignKey("users.id"), index=True)
    token_hash: Mapped[str] = mapped_column(String(64), unique=True)
    expires_at: Mapped[datetime]


class RegisterIn(BaseModel):
    name: str = Field(min_length=1, max_length=100)
    email: str = Field(pattern=r"^[^@\s]+@[^@\s]+\.[^@\s]+$", max_length=255)
    password: str = Field(min_length=8, max_length=128)


class LoginIn(BaseModel):
    email: str
    password: str


class RefreshIn(BaseModel):
    refresh_token: str


def hash_password(password, salt=None):
    salt = salt or secrets.token_hex(16)
    digest = hashlib.scrypt(password.encode(), salt=salt.encode(), n=2**14, r=8, p=1)
    return f"{salt}${digest.hex()}"


def check_password(password, stored):
    salt = stored.split("$")[0]
    return hmac.compare_digest(hash_password(password, salt), stored)


def sha256(value):
    return hashlib.sha256(value.encode()).hexdigest()


def issue_tokens(db, user):
    """Short-lived JWT plus a random refresh token; only the hash is stored."""
    claims = {
        "sub": str(user.id),
        "role": user.role,
        "exp": datetime.now(timezone.utc) + timedelta(minutes=ACCESS_MINUTES),
    }
    refresh = secrets.token_urlsafe(32)
    db.add(
        RefreshToken(
            user_id=user.id,
            token_hash=sha256(refresh),
            expires_at=utcnow() + timedelta(days=REFRESH_DAYS),
        )
    )
    db.commit()
    return {
        "user_id": user.id,
        "token": jwt.encode(claims, JWT_SECRET, algorithm="HS256"),
        "refresh_token": refresh,
    }


def create_admin():
    """Optional first admin, taken from the Kubernetes Secret."""
    email, password = os.getenv("ADMIN_EMAIL"), os.getenv("ADMIN_PASSWORD")
    if not email or not password:
        return
    with Session() as db:
        if db.scalar(select(User).where(User.email == email.lower())):
            return
        db.add(
            User(
                name="Admin",
                email=email.lower(),
                password_hash=hash_password(password),
                role="admin",
            )
        )
        try:
            db.commit()
        except IntegrityError:
            db.rollback()  # the other replica created it first


app = make_app("Auth Service", create_admin)


@app.post("/auth/register", status_code=201)
def register(body: RegisterIn):
    with Session() as db:
        user = User(
            name=body.name,
            email=body.email.lower(),
            password_hash=hash_password(body.password),
            role="user",
        )
        db.add(user)
        try:
            db.flush()
        except IntegrityError as exc:
            raise AppError(409, "EMAIL_TAKEN", "Email is already registered") from exc
        return ok(issue_tokens(db, user), 201)


@app.post("/auth/login")
def login(body: LoginIn):
    with Session() as db:
        user = db.scalar(select(User).where(User.email == body.email.lower()))
        if not user or not check_password(body.password, user.password_hash):
            raise AppError(401, "BAD_CREDENTIALS", "Wrong email or password")
        return ok(issue_tokens(db, user))


@app.post("/auth/refresh")
def refresh(body: RefreshIn):
    """Swap a refresh token for new tokens. Each refresh token works once."""
    with Session() as db:
        row = db.scalar(
            select(RefreshToken).where(
                RefreshToken.token_hash == sha256(body.refresh_token)
            )
        )
        if not row or row.expires_at < utcnow():
            raise AppError(401, "BAD_REFRESH_TOKEN", "Refresh token invalid or expired")
        used = db.execute(delete(RefreshToken).where(RefreshToken.id == row.id))
        if used.rowcount != 1:
            raise AppError(401, "BAD_REFRESH_TOKEN", "Refresh token already used")
        return ok(issue_tokens(db, db.get(User, row.user_id)))


@app.get("/auth/verify")
def verify(authorization: str = Header(default="")):
    scheme, _, token = authorization.partition(" ")
    if scheme.lower() != "bearer" or not token:
        raise AppError(401, "NO_TOKEN", "Send 'Authorization: Bearer <token>'")
    try:
        claims = jwt.decode(token, JWT_SECRET, algorithms=["HS256"])
    except jwt.PyJWTError as exc:
        raise AppError(401, "BAD_TOKEN", "Token invalid or expired") from exc
    return ok({"user_id": int(claims["sub"]), "role": claims["role"]})
