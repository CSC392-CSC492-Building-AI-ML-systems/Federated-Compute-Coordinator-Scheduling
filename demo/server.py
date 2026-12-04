"""Serve the demo page and drive the real coordinator + harness from it.

Usage: python -m demo.server   then open http://localhost:8050

The page asks for one tick at a time, so its speed buttons set the pace and the
coordinator never runs ahead of what is on screen.
"""

import asyncio
from contextlib import asynccontextmanager
from pathlib import Path

import uvicorn
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from pydantic import BaseModel

from demo.engine import FaultError, new_engine

HERE = Path(__file__).resolve().parent
state = {"engine": None}
lock = asyncio.Lock()


async def replace(tour: bool, until: int):
    old = state["engine"]
    state["engine"] = await new_engine(tour, until)
    if old is not None:
        await old.close()


@asynccontextmanager
async def lifespan(app: FastAPI):
    await replace(tour=False, until=8)
    yield
    await state["engine"].close()


app = FastAPI(title="Coordinator demo", lifespan=lifespan)


class ResetRequest(BaseModel):
    tour: bool = True
    t: int = 0


class FaultRequest(BaseModel):
    provider_id: str
    fault: str


class BurstRequest(BaseModel):
    n: int = 10


@app.get("/")
async def index():
    return FileResponse(HERE / "index.html")


@app.get("/tour.js")
async def tour_recording():
    return FileResponse(HERE / "tour.js", media_type="text/javascript")


@app.get("/api/frame")
async def frame():
    async with lock:
        return state["engine"].frame(with_log=True)


@app.post("/api/reset")
async def reset(body: ResetRequest):
    """Start a run; with t > 0 this is a seek: the seeded run is replayed to second t."""
    async with lock:
        until = max(0, min(body.t, 600)) if body.tour else 8
        await replace(body.tour, until)
        return state["engine"].frame(with_log=True)


@app.post("/api/tick")
async def tick():
    async with lock:
        engine = state["engine"]
        await engine.tick()
        return engine.frame()


@app.post("/api/fault")
async def fault(body: FaultRequest):
    async with lock:
        engine = state["engine"]
        engine.events = []
        try:
            await engine.apply_fault(body.provider_id, body.fault)
        except FaultError as error:
            raise HTTPException(status_code=409, detail=str(error)) from error
        return engine.frame()


@app.post("/api/burst")
async def burst(body: BurstRequest):
    async with lock:
        engine = state["engine"]
        engine.events = []
        await engine.burst(max(1, min(body.n, 50)))
        return engine.frame()


def main():
    print("Demo running at http://localhost:8050")
    uvicorn.run(app, host="127.0.0.1", port=8050, log_level="warning")


if __name__ == "__main__":
    main()
