"""Open-loop traffic for the demo services.

Base traffic enters through the gateway at fixed rates. The injector adds
direct traffic to one service (a saturation incident) or a steady stream of
messages on a topic (a backlog for the workers) through the admin endpoints.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
from collections.abc import AsyncIterator
from typing import Any

import httpx
from aiokafka import AIOKafkaProducer
from fastapi import FastAPI
from prometheus_client import Counter, make_asgi_app

SENT = Counter("sg_loadgen_requests_total", "Requests sent", ["target", "code"])
PRODUCED = Counter("sg_loadgen_produced_total", "Extra messages produced", ["topic"])
DROPPED = Counter("sg_loadgen_dropped_total", "Requests not sent because too many were open")

BASE_RATES = {"browse": 20.0, "cart": 10.0, "checkout": 5.0, "account": 5.0}
MAX_OPEN = 800


class Load:
    def __init__(self, base: dict[str, float], kafka: str) -> None:
        self.base = base
        self.extra: dict[str, float] = {}
        self.extra_cpu_ms: dict[str, float] = {}
        self.produce: dict[str, float] = {}
        self.kafka = kafka
        self.open = 0
        # A new connection per request, as the services make: kept-alive
        # connections stay on the replicas that existed when they opened, so a
        # scale-out would never see any of the traffic.
        self.client = httpx.AsyncClient(
            timeout=5,
            limits=httpx.Limits(max_connections=MAX_OPEN, max_keepalive_connections=0),
        )
        self.tasks: dict[str, asyncio.Task[None]] = {}
        self.pending: set[asyncio.Task[None]] = set()

    def start(self) -> None:
        for route, rate in self.base.items():
            self.tasks[f"gw:{route}"] = asyncio.create_task(
                self.stream(f"http://gateway/{route}", route, lambda r=rate: r)
            )

    def set_extra(self, target: str, rate: float, cpu_ms: float = 0) -> None:
        self.extra[target] = rate
        self.extra_cpu_ms[target] = cpu_ms
        key = f"extra:{target}"
        if key not in self.tasks:
            self.tasks[key] = asyncio.create_task(
                self.stream(
                    f"http://{target}/work",
                    target,
                    lambda: self.extra.get(target, 0),
                    lambda: {"cpu_ms": self.extra_cpu_ms.get(target, 0)},
                )
            )

    async def stream(self, url: str, label: str, rate: Any, params: Any = dict) -> None:
        loop = asyncio.get_running_loop()
        next_at = loop.time()
        while True:
            r = rate()
            if r <= 0:
                await asyncio.sleep(0.5)
                next_at = loop.time()
                continue
            next_at += 1 / r
            await asyncio.sleep(max(0, next_at - loop.time()))
            if self.open >= MAX_OPEN:
                DROPPED.inc()
                continue
            # Open loop: a slow service must not slow the arrivals down.
            t = asyncio.create_task(self.send(url, label, params()))
            self.pending.add(t)
            t.add_done_callback(self.pending.discard)

    async def send(self, url: str, label: str, params: dict[str, float]) -> None:
        self.open += 1
        try:
            resp = await self.client.post(url, content=b"{}", params=params)
            SENT.labels(label, str(resp.status_code)).inc()
        except httpx.HTTPError:
            SENT.labels(label, "error").inc()
        finally:
            self.open -= 1

    def set_produce(self, topic: str, rate: float) -> None:
        self.produce[topic] = rate
        key = f"produce:{topic}"
        if key not in self.tasks:
            self.tasks[key] = asyncio.create_task(self.produce_stream(topic))

    async def produce_stream(self, topic: str) -> None:
        # A steady stream rather than a burst: a backlog that drains on its own
        # would say nothing about whether scaling the consumers helped.
        producer = AIOKafkaProducer(bootstrap_servers=self.kafka, linger_ms=20)
        await producer.start()
        loop = asyncio.get_running_loop()
        next_at = loop.time()
        try:
            while True:
                r = self.produce.get(topic, 0)
                if r <= 0:
                    await asyncio.sleep(0.5)
                    next_at = loop.time()
                    continue
                # Batches of 10 keep the sleep granularity sane at high rates.
                next_at += 10 / r
                await asyncio.sleep(max(0, next_at - loop.time()))
                for _ in range(10):
                    await producer.send(topic, b'{"extra": true}')
                PRODUCED.labels(topic).inc(10)
        finally:
            await producer.stop()


def create_app() -> FastAPI:
    base = json.loads(os.environ.get("RATES", json.dumps(BASE_RATES)))
    load = Load(base, os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"))

    @contextlib.asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        load.start()
        yield
        for t in load.tasks.values():
            t.cancel()

    app = FastAPI(lifespan=lifespan)
    app.mount("/metrics", make_asgi_app())

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/state")
    async def state() -> dict[str, dict[str, float]]:
        return {"extra": load.extra, "produce": load.produce}

    @app.post("/extra")
    async def extra(body: dict[str, Any]) -> dict[str, float]:
        load.set_extra(str(body["target"]), float(body["rate"]), float(body.get("cpu_ms", 0)))
        return load.extra

    @app.post("/produce")
    async def produce(body: dict[str, Any]) -> dict[str, float]:
        load.set_produce(str(body["topic"]), float(body["rate"]))
        return load.produce

    return app


def main() -> None:
    import uvicorn

    uvicorn.run(create_app(), host="0.0.0.0", port=8080, log_level="warning")


if __name__ == "__main__":
    main()
