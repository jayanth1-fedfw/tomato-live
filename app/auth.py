import asyncio
import hashlib
import hmac
import os
import time
from dataclasses import dataclass
from typing import Literal

import jwt
from fastapi import APIRouter, Depends
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel, EmailStr, Field

from . import config, db
from .errors import ApiError
from .ratelimit import limit

router = APIRouter(prefix="/api/auth", tags=["auth"])
bearer = HTTPBearer(auto_error=False)


@dataclass
class Actor:
    id: str
    role: str


def make_token(user_id: str, role: str) -> str:
    now = int(time.time())
    return jwt.encode({"sub": user_id, "role": role, "iat": now, "exp": now + 7 * 86400},
                      config.JWT_SECRET, algorithm="HS256")


def decode_token(token: str) -> Actor:
    try:
        claims = jwt.decode(token, config.JWT_SECRET, algorithms=["HS256"],
                            options={"require": ["sub", "role", "exp"]})
    except jwt.PyJWTError:
        raise ApiError(401, "UNAUTHORIZED", "Invalid or expired token")
    return Actor(claims["sub"], claims["role"])


def require(*roles: str):
    """Dependency: a valid JWT whose role is one of `roles` (admin always passes)."""
    async def dependency(cred: HTTPAuthorizationCredentials | None = Depends(bearer)) -> Actor:
        if cred is None:
            raise ApiError(401, "UNAUTHORIZED", "Missing bearer token")
        actor = decode_token(cred.credentials)
        if roles and actor.role not in roles and actor.role != "admin":
            raise ApiError(403, "FORBIDDEN", f"Requires role: {', '.join(roles)}")
        return actor
    return dependency


def hash_password(password: str, salt: bytes | None = None) -> str:
    salt = salt or os.urandom(16)
    digest = hashlib.scrypt(password.encode(), salt=salt, n=2**14, r=8, p=1)
    return f"{salt.hex()}:{digest.hex()}"


def check_password(password: str, stored: str) -> bool:
    salt = bytes.fromhex(stored.split(":")[0])
    return hmac.compare_digest(hash_password(password, salt), stored)


class Register(BaseModel):
    role: Literal["customer", "restaurant", "rider"]  # admin cannot self-register
    email: EmailStr
    password: str = Field(min_length=8, max_length=128)
    name: str = Field(min_length=1, max_length=80)
    lat: float | None = Field(None, ge=-85, le=85)
    lng: float | None = Field(None, ge=-180, le=180)
    capacity: int = Field(2, ge=1, le=5)


class Login(BaseModel):
    email: EmailStr
    password: str = Field(max_length=128)


@router.post("/register", status_code=201)
async def register(body: Register):
    await limit(f"register:{body.email}", 5, 60)
    if body.role == "restaurant" and (body.lat is None or body.lng is None):
        raise ApiError(400, "VALIDATION_ERROR", "Restaurants need lat and lng")
    user_id = db.new_id(body.role[:4])
    hashed = await asyncio.to_thread(hash_password, body.password)
    async with db.pool.acquire() as c, c.transaction():
        created = await c.fetchval(
            "INSERT INTO users(id,role,email,password_hash,name,lat,lng) VALUES($1,$2,$3,$4,$5,$6,$7) "
            "ON CONFLICT (email) DO NOTHING RETURNING id",
            user_id, body.role, body.email.lower(), hashed, body.name, body.lat, body.lng)
        if not created:
            raise ApiError(409, "EMAIL_TAKEN", "An account with this email already exists")
        if body.role == "rider":
            await c.execute("INSERT INTO riders(id,capacity) VALUES($1,$2)", user_id, body.capacity)
    return {"id": user_id, "role": body.role, "token": make_token(user_id, body.role)}


@router.post("/login")
async def login(body: Login):
    await limit(f"login:{body.email.lower()}", 10, 60)
    user = await db.pool.fetchrow("SELECT id,role,password_hash FROM users WHERE email=$1", body.email.lower())
    if not user or not user["password_hash"] or not await asyncio.to_thread(
            check_password, body.password, user["password_hash"]):
        raise ApiError(401, "UNAUTHORIZED", "Wrong email or password")
    return {"id": user["id"], "role": user["role"], "token": make_token(user["id"], user["role"])}


async def seed_admin() -> None:
    if not config.ADMIN_PASSWORD:
        return
    await db.pool.execute(
        "INSERT INTO users(id,role,email,password_hash,name) VALUES($1,'admin',$2,$3,'Admin') "
        "ON CONFLICT (email) DO NOTHING",
        db.new_id("admin"), config.ADMIN_EMAIL.lower(), hash_password(config.ADMIN_PASSWORD))
