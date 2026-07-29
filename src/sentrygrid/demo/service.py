"""One demo service. ROLE picks which of the twelve it is.

Faults come from two places. A release carries them in its environment
(FAULT_*), so a bad version misbehaves from its first request. The injector
sets the rest at run time through /admin/fault, the way a real replica goes bad
while its siblings stay healthy.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import random
import sys
import time
from collections.abc import AsyncIterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx
import psycopg
import psycopg_pool
import redis.asyncio as aioredis
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from fastapi import FastAPI, Request, Response
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.trace import Status, StatusCode
from prometheus_client import Counter, Gauge, Histogram, make_asgi_app

from sentrygrid.demo.topology import ROLES, Role, Step

REQUESTS = Counter("sg_requests_total", "Requests served", ["route", "code"])
LATENCY = Histogram(
    "sg_request_seconds",
    "Request latency",
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5),
)
INFLIGHT = Gauge("sg_inflight", "Requests in progress")
DOWNSTREAM = Counter("sg_downstream_total", "Calls to dependencies", ["target", "outcome"])
CPU_LIMIT = Gauge("sg_cpu_limit_cores", "CPU limit of this container")
CONSUMED = Counter("sg_consumed_total", "Messages consumed", ["outcome"])
CONSUME_TIME = Histogram(
    "sg_consume_seconds",
    "Time to handle one consumed message",
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5),
)
LAG = Gauge("sg_consumer_lag", "Messages behind the end of the assigned partitions")
VERSION = Gauge("sg_version_info", "Running version", ["version"])

TIMEOUT_S = 2.0
SCHEMA = (
    "CREATE TABLE IF NOT EXISTS events "
    "(id bigserial PRIMARY KEY, role text, body text, at timestamptz DEFAULT now())"
)
INSERT = "INSERT INTO events (role, body) VALUES (%s, %s)"


@dataclass
class Config:
    role: Role
    version: str
    error_rate: float
    latency_ms: float
    cpu_ms: float
    base_cpu_ms: float
    crash: bool
    unready: bool
    consume_ms: float
    state_dir: Path
    redis_url: str
    pg_dsn: str
    kafka: str

    @staticmethod
    def from_env() -> Config:
        env = os.environ.get
        return Config(
            role=ROLES[env("ROLE", "search")],
            version=env("VERSION", "dev"),
            error_rate=float(env("FAULT_ERROR_RATE", "0")),
            latency_ms=float(env("FAULT_LATENCY_MS", "0")),
            cpu_ms=float(env("FAULT_CPU_MS", "0")),
            base_cpu_ms=float(env("BASE_CPU_MS", "2")),
            crash=env("FAULT_CRASH", "") == "true",
            unready=env("FAULT_UNREADY", "") == "true",
            consume_ms=float(env("FAULT_CONSUME_MS", "0")),
            state_dir=Path(env("STATE_DIR", "/tmp/sentrygrid-state")),
            redis_url=env("REDIS_URL", "redis://redis:6379/0"),
            pg_dsn=env("PG_DSN", "postgresql://demo:demo@postgres:5432/demo"),
            kafka=env("KAFKA_BOOTSTRAP", "kafka:9092"),
        )


def peer(step: Step) -> str:
    # Blame names what was called: the broker for a produce, not the topic.
    return "kafka" if step.kind == "kafka" else step.target


def burn(ms: float) -> None:
    # Deliberately blocks the event loop: a CPU-bound handler is what makes a
    # single process saturate under load instead of only getting slower.
    end = time.perf_counter() + ms / 1000
    while time.perf_counter() < end:
        pass


def check_state(state_dir: Path) -> None:
    # Local state survives a container restart but not a new pod, which is
    # what makes a corrupted file a crash loop that only an eviction ends.
    state_dir.mkdir(parents=True, exist_ok=True)
    f = state_dir / "state.json"
    if f.exists():
        json.loads(f.read_text())
    f.write_text(json.dumps({"started": time.time()}))


class Runtime:
    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg
        self.hang = asyncio.Event()
        # A connection per call, so kube-proxy spreads calls over every replica.
        # Kept-alive connections stick to whichever replica they first reached,
        # and a wedged replica would then see almost no traffic at all.
        self.http = httpx.AsyncClient(
            timeout=TIMEOUT_S, limits=httpx.Limits(max_keepalive_connections=0)
        )
        self.redis: aioredis.Redis | None = None
        self.pg: psycopg_pool.AsyncConnectionPool | None = None
        self.producer: AIOKafkaProducer | None = None
        self.connecting: asyncio.Task[None] | None = None
        self.tracer = trace.get_tracer("sentrygrid.demo")

    def needs(self, kind: str) -> bool:
        r = self.cfg.role
        return any(s.kind == kind for s in r.steps) or (
            kind == "kafka" and r.produces_on_consume is not None
        )

    async def start(self) -> None:
        if self.needs("redis"):
            self.redis = aioredis.from_url(
                self.cfg.redis_url, socket_timeout=TIMEOUT_S, socket_connect_timeout=TIMEOUT_S
            )
        if self.needs("postgres"):
            self.pg = psycopg_pool.AsyncConnectionPool(
                self.cfg.pg_dsn, min_size=1, max_size=4, timeout=TIMEOUT_S, open=False
            )
            await self.pg.open(wait=False)
        if self.needs("kafka"):
            self.connecting = asyncio.create_task(self.connect_producer())

    async def connect_producer(self) -> None:
        # Retried in the background: exiting because Kafka is not up yet would
        # restart the pod and look exactly like the crash loops being detected.
        while True:
            producer = AIOKafkaProducer(
                bootstrap_servers=self.cfg.kafka, request_timeout_ms=int(TIMEOUT_S * 1000)
            )
            try:
                await producer.start()
            except Exception:
                await producer.stop()
                await asyncio.sleep(2)
                continue
            self.producer = producer
            return

    async def stop(self) -> None:
        if self.connecting:
            self.connecting.cancel()
        await self.http.aclose()
        if self.producer:
            await self.producer.stop()
        if self.pg:
            await self.pg.close()
        if self.redis:
            await self.redis.aclose()

    async def call(self, step: Step, payload: bytes) -> None:
        with self.tracer.start_as_current_span(
            f"{step.kind} {step.target}", kind=trace.SpanKind.CLIENT
        ) as span:
            span.set_attribute("peer.service", peer(step))
            try:
                await asyncio.wait_for(self._call(step, payload), TIMEOUT_S)
            except Exception as e:
                outcome = "timeout" if isinstance(e, TimeoutError) else "error"
                DOWNSTREAM.labels(peer(step), outcome).inc()
                span.set_status(Status(StatusCode.ERROR, outcome))
                raise
            DOWNSTREAM.labels(peer(step), "ok").inc()

    async def _call(self, step: Step, payload: bytes) -> None:
        if step.kind == "http":
            r = await self.http.post(f"http://{step.target}/work", content=payload)
            r.raise_for_status()
        elif step.kind == "redis":
            assert self.redis is not None
            key = f"{self.cfg.role.name}:{random.randrange(1000)}"
            await self.redis.set(key, payload, ex=300)
            await self.redis.get(key)
        elif step.kind == "postgres":
            assert self.pg is not None
            async with self.pg.connection() as conn:
                try:
                    await conn.execute(
                        INSERT, (self.cfg.role.name, payload.decode(errors="replace"))
                    )
                except psycopg.errors.UndefinedTable:
                    # Postgres keeps its data in the pod, so a new Postgres pod
                    # starts empty; the table is made again on first use.
                    await conn.rollback()
                    await conn.execute(SCHEMA)
                    await conn.execute(
                        INSERT, (self.cfg.role.name, payload.decode(errors="replace"))
                    )
        elif step.kind == "kafka":
            if self.producer is None:
                raise ConnectionError("kafka producer not connected yet")
            await self.producer.send_and_wait(step.target, payload)

    async def work(self, payload: bytes, extra_cpu_ms: float = 0) -> int:
        if self.hang.is_set():
            # A wedged replica: liveness still answers, real work never does.
            await asyncio.Event().wait()
        burn(self.cfg.base_cpu_ms + self.cfg.cpu_ms + extra_cpu_ms)
        if self.cfg.latency_ms:
            await asyncio.sleep(self.cfg.latency_ms / 1000)
        if random.random() < self.cfg.error_rate:
            return 500
        try:
            for step in self.cfg.role.steps:
                await self.call(step, payload)
        except Exception:
            return 503
        return 200


async def ensure_schema(dsn: str) -> None:
    async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as conn:
        await conn.execute(SCHEMA)


async def consume(rt: Runtime) -> None:
    while True:
        try:
            await consume_once(rt)
        except asyncio.CancelledError:
            raise
        except Exception:
            await asyncio.sleep(2)


async def consume_once(rt: Runtime) -> None:
    role = rt.cfg.role
    assert role.consumes is not None
    consumer = AIOKafkaConsumer(
        role.consumes,
        bootstrap_servers=rt.cfg.kafka,
        group_id=role.name,
        enable_auto_commit=True,
        auto_offset_reset="latest",
    )
    await consumer.start()
    lag_task = asyncio.create_task(report_lag(consumer))
    try:
        async for msg in consumer:
            if rt.hang.is_set():
                await asyncio.Event().wait()
            start = time.perf_counter()
            burn(rt.cfg.base_cpu_ms + rt.cfg.cpu_ms)
            if rt.cfg.consume_ms:
                await asyncio.sleep(rt.cfg.consume_ms / 1000)
            body = msg.value or b""
            try:
                for step in role.steps:
                    await rt.call(step, body)
                if role.produces_on_consume:
                    await rt.call(Step("kafka", role.produces_on_consume), body)
                CONSUMED.labels("ok").inc()
            except Exception:
                CONSUMED.labels("error").inc()
            CONSUME_TIME.observe(time.perf_counter() - start)
    finally:
        lag_task.cancel()
        await consumer.stop()


async def report_lag(consumer: AIOKafkaConsumer) -> None:
    while True:
        await asyncio.sleep(5)
        parts: set[TopicPartition] = consumer.assignment()
        if not parts:
            LAG.set(0)
            continue
        with contextlib.suppress(Exception):
            ends = await consumer.end_offsets(list(parts))
            behind = 0
            for p in parts:
                behind += max(0, ends[p] - await consumer.position(p))
            LAG.set(behind)


def setup_tracing(cfg: Config) -> None:
    resource = Resource.create(
        {
            "service.name": cfg.role.name,
            "service.version": cfg.version,
            "deployment.track": os.environ.get("TRACK", "stable"),
        }
    )
    provider = TracerProvider(resource=resource)
    if os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT"):
        provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))
    trace.set_tracer_provider(provider)


def create_app(cfg: Config) -> FastAPI:
    setup_tracing(cfg)
    rt = Runtime(cfg)

    @contextlib.asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        await rt.start()
        tasks = []
        if rt.pg is not None:
            tasks.append(asyncio.create_task(retry_schema(cfg.pg_dsn)))
        if cfg.role.consumes:
            tasks.append(asyncio.create_task(consume(rt)))
        yield
        for t in tasks:
            t.cancel()
        await rt.stop()

    app = FastAPI(lifespan=lifespan)
    app.mount("/metrics", make_asgi_app())
    CPU_LIMIT.set(float(os.environ.get("CPU_LIMIT_MILLICORES", "1000")) / 1000)
    VERSION.labels(cfg.version).set(1)

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/readyz")
    async def readyz(response: Response) -> dict[str, str]:
        if cfg.unready:
            response.status_code = 503
            return {"status": "unready"}
        return {"status": "ready"}

    @app.post("/admin/fault")
    async def fault(body: dict[str, Any]) -> dict[str, str]:
        if body.get("hang"):
            rt.hang.set()
        if body.get("corrupt_state"):
            (cfg.state_dir / "state.json").write_text("{corrupt")
            asyncio.get_running_loop().call_later(0.1, os._exit, 1)
        return {"status": "applied"}

    async def serve(route: str, request: Request) -> Response:
        payload = await request.body() or b"{}"
        INFLIGHT.inc()
        start = time.perf_counter()
        try:
            if route == "work":
                # Extra CPU asked for by the request itself: a load spike made
                # of heavy requests, which costs the load generator far less
                # than the same demand made of cheap ones.
                code = await rt.work(payload, float(request.query_params.get("cpu_ms", 0)))
            else:
                code = await forward(rt, route, payload)
        finally:
            INFLIGHT.dec()
            LATENCY.observe(time.perf_counter() - start)
        REQUESTS.labels(route, str(code)).inc()
        return Response(status_code=code)

    @app.post("/work")
    async def work(request: Request) -> Response:
        return await serve("work", request)

    if cfg.role.routes:

        @app.post("/{route}")
        async def route(route: str, request: Request) -> Response:
            if route not in cfg.role.routes:
                return Response(status_code=404)
            return await serve(route, request)

    FastAPIInstrumentor.instrument_app(app, excluded_urls="healthz,readyz,metrics")
    HTTPXClientInstrumentor().instrument()
    return app


async def forward(rt: Runtime, route: str, payload: bytes) -> int:
    if rt.hang.is_set():
        await asyncio.Event().wait()
    burn(rt.cfg.base_cpu_ms + rt.cfg.cpu_ms)
    if rt.cfg.latency_ms:
        await asyncio.sleep(rt.cfg.latency_ms / 1000)
    if random.random() < rt.cfg.error_rate:
        return 500
    try:
        await rt.call(Step("http", rt.cfg.role.routes[route]), payload)
    except Exception:
        return 502
    return 200


async def retry_schema(dsn: str) -> None:
    while True:
        try:
            await ensure_schema(dsn)
            return
        except Exception:
            await asyncio.sleep(2)


def main() -> None:
    import uvicorn

    cfg = Config.from_env()
    if cfg.crash:
        time.sleep(1)
        sys.exit("release built to crash at start")
    check_state(cfg.state_dir)
    uvicorn.run(create_app(cfg), host="0.0.0.0", port=8080, log_level="warning")


if __name__ == "__main__":
    main()
