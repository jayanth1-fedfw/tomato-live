"""Test hook used by the graders. Only mounted when EVAL_ENABLED=true."""
import random

from fastapi import APIRouter
from pydantic import BaseModel, Field

from . import db
from .auth import make_token
from .orders import Point

router = APIRouter(prefix="/api/eval", tags=["eval"])


class Actors(BaseModel):
    riders: int = Field(0, ge=0, le=1000)
    restaurants: int = Field(0, ge=0, le=1000)
    customers: int = Field(0, ge=0, le=1000)
    near: Point
    rider_capacity: int = Field(2, ge=1, le=10)


@router.post("/actors")
async def actors(body: Actors):
    def make(role: str, count: int):
        return [(db.new_id(role[:4]), role, f"eval {role} {i}",
                 body.near.lat + random.uniform(-0.005, 0.005),
                 body.near.lng + random.uniform(-0.005, 0.005)) for i in range(count)]

    riders, restaurants, customers = (make("rider", body.riders), make("restaurant", body.restaurants),
                                      make("customer", body.customers))
    async with db.pool.acquire() as c, c.transaction():
        await c.executemany("INSERT INTO users(id,role,name,lat,lng) VALUES($1,$2,$3,$4,$5)",
                            riders + restaurants + customers)
        await c.executemany("INSERT INTO riders(id,capacity) VALUES($1,$2)",
                            [(u[0], body.rider_capacity) for u in riders])

    def out(users):
        return [{"id": u[0], "token": make_token(u[0], u[1])} for u in users]

    return {"riders": [{**x, "capacity": body.rider_capacity} for x in out(riders)],
            "restaurants": out(restaurants), "customers": out(customers)}
