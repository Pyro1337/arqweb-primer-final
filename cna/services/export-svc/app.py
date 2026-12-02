import os
import json
import uuid
import logging
import sys
import time
from datetime import datetime, timezone

import redis.asyncio as redis
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import Response
from pydantic import BaseModel
import hashlib
import re
from fastapi import Header
from fastapi.responses import JSONResponse
from queue_helpers import (CREATE_JOB, CREATE_JOB_IDEM, CANCEL_JOB, DRAIN_DURATIONS, DURATIONS, GROUP,
                           IDEMPOTENCY_TTL, STREAM, IO_TIMEOUT, LEGACY_QUEUE, LEGACY_PROCESSING,
                           LEGACY_PREFLIGHT)
from prometheus_client import Counter, Histogram, Gauge, CONTENT_TYPE_LATEST, generate_latest

REDIS_URL = os.environ.get("REDIS_URL", "redis://export-redis:6379/0")

logging.basicConfig(stream=sys.stdout, level=logging.INFO, format="%(message)s")
log = logging.getLogger("export-svc-api")

REQUEST_COUNT = Counter(
    "http_requests_total", "Peticiones HTTP recibidas", ["method", "path", "status"]
)
REQUEST_LATENCY = Histogram(
    "http_request_duration_seconds", "Duracion de las peticiones HTTP", ["method", "path"]
)
EXPORT_JOBS = Gauge("export_jobs_total", "Jobs de exportacion acumulados (claves en redis)")
EXPORT_QUEUE_DEPTH = Gauge("export_queue_depth", "Trabajos encolados que ningun worker tomo todavia")
EXPORT_JOB_DURATION = Histogram(
    "export_job_duration_seconds", "Duracion del procesamiento de un trabajo (running -> estado final)",
    ["status"], buckets=(0.1, 0.25, 0.5, 1, 2, 5, 10, 20, 30, 60, 120),
)
IDEMPOTENCY_KEY_RE = re.compile(r"[A-Za-z0-9_.:-]{1,128}")

app = FastAPI(title="export-svc")
r = None


@app.middleware("http")
async def metrics_middleware(request: Request, call_next):
    start = time.monotonic()
    response = await call_next(request)
    duration = time.monotonic() - start
    path = request.url.path
    REQUEST_COUNT.labels(method=request.method, path=path, status=response.status_code).inc()
    REQUEST_LATENCY.labels(method=request.method, path=path).observe(duration)
    return response


def jlog(**kwargs):
    kwargs.setdefault("timestamp", datetime.now(timezone.utc).isoformat())
    kwargs.setdefault("service", "export-svc")
    log.info(json.dumps(kwargs))


class ExportRequest(BaseModel):
    repo: str
    format: str
    scope: str = "activity"


@app.on_event("startup")
async def startup():
    global r
    r = redis.from_url(REDIS_URL, decode_responses=True,
                       socket_timeout=IO_TIMEOUT, socket_connect_timeout=IO_TIMEOUT)
    try:
        await r.eval(LEGACY_PREFLIGHT, 2, LEGACY_QUEUE, LEGACY_PROCESSING)
    except Exception:
        await r.aclose()
        raise RuntimeError("export queue preflight failed: check legacy backlog and Redis") from None


@app.on_event("shutdown")
async def shutdown():
    if r is not None:
        await r.aclose()


@app.get("/healthz")
async def healthz():
    return {"status": "ok"}


@app.get("/readyz")
async def readyz():
    try:
        await r.ping()
        await r.eval(LEGACY_PREFLIGHT, 2, LEGACY_QUEUE, LEGACY_PROCESSING)
    except Exception:
        raise HTTPException(status_code=503, detail="redis no disponible")
    return {"status": "ready"}


async def queue_depth():
    try:
        groups = await r.xinfo_groups(STREAM)
    except Exception:
        return 0  # el stream todavia no existe: no hay nada encolado
    group = next((g for g in groups if g.get("name") == GROUP), None)
    if group is None:
        return await r.xlen(STREAM)
    return int(group.get("lag") or 0)


@app.get("/metrics")
async def metrics():
    total = await r.dbsize()
    EXPORT_JOBS.set(total)
    EXPORT_QUEUE_DEPTH.set(await queue_depth())
    # los workers no exponen HTTP: dejan cada duracion en Redis y aca se vuelca al histograma
    for item in await r.eval(DRAIN_DURATIONS, 1, DURATIONS) or []:
        status, _, seconds = str(item).partition(" ")
        try:
            EXPORT_JOB_DURATION.labels(status=status).observe(max(0.0, float(seconds)))
        except ValueError:
            continue
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


def body_hash(req: "ExportRequest") -> str:
    canonical = json.dumps(req.model_dump(), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


@app.post("/v2/exports", status_code=202, responses={
    400: {"description": "Formato o Idempotency-Key invalidos"},
    422: {"description": "Idempotency-Key reutilizada con otro cuerpo (o cuerpo invalido)"},
    503: {"description": "Cola no disponible"}})
async def create_export(req: ExportRequest,
                        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key")):
    if req.format not in ("csv", "pdf"):
        raise HTTPException(status_code=400, detail="formato invalido")
    if idempotency_key is not None and not IDEMPOTENCY_KEY_RE.fullmatch(idempotency_key):
        raise HTTPException(status_code=400, detail="Idempotency-Key invalida")
    job_id = f"job-{uuid.uuid4().hex[:8]}"
    job = {"job_id": job_id, "status": "queued", "repo": req.repo, "format": req.format,
           "scope": req.scope, "attempts": 0, "created_at": time.time()}
    try:
        if idempotency_key is None:
            await r.eval(CREATE_JOB, 4, f"job:{job_id}", STREAM,
                         LEGACY_QUEUE, LEGACY_PROCESSING, job_id, json.dumps(job))
            outcome = "created"
        else:
            outcome, job_id = await r.eval(
                CREATE_JOB_IDEM, 4, f"idem:{idempotency_key}", STREAM, LEGACY_QUEUE,
                LEGACY_PROCESSING, job_id, json.dumps(job), body_hash(req), IDEMPOTENCY_TTL)
    except Exception:
        raise HTTPException(status_code=503, detail="export queue unavailable") from None
    if outcome == "conflict":
        jlog(level="warning", event="idempotency_conflict", job_id=job_id, worker_id=None)
        return JSONResponse(status_code=422, content={
            "detail": "Idempotency-Key ya usada con un cuerpo distinto", "job_id": job_id})
    if outcome == "replay":
        raw = await r.get(f"job:{job_id}")
        jlog(level="info", event="idempotency_replay", job_id=job_id, worker_id=None)
        return JSONResponse(status_code=202, content=json.loads(raw) if raw else {"job_id": job_id},
                            headers={"Idempotent-Replayed": "true"})
    jlog(level="info", event="export_queued", message="job encolado", job_id=job_id,
         worker_id=None, status="queued")
    return job


@app.get("/v2/exports/{job_id}", responses={404: {"description": "Trabajo inexistente"}})
async def get_export(job_id: str):
    raw = await r.get(f"job:{job_id}")
    if not raw:
        raise HTTPException(status_code=404, detail="job no encontrado")
    return json.loads(raw)


@app.delete("/v2/exports/{job_id}", responses={
    202: {"description": "Trabajo en running: cancelacion pedida, el worker lo marca cancelled"},
    404: {"description": "Trabajo inexistente"},
    409: {"description": "El trabajo ya termino (done o failed)"},
    503: {"description": "Cola no disponible"}})
async def cancel_export(job_id: str):
    try:
        outcome, raw = await r.eval(CANCEL_JOB, 1, f"job:{job_id}")
    except Exception:
        raise HTTPException(status_code=503, detail="export queue unavailable") from None
    if outcome == "missing":
        raise HTTPException(status_code=404, detail="job no encontrado")
    job = json.loads(raw)
    if outcome == "conflict":
        return JSONResponse(status_code=409, content={
            "detail": f"el trabajo ya esta en estado {job.get('status')}", "job_id": job_id,
            "status": job.get("status")})
    if outcome == "cancelling":
        # el worker que lo tiene lo detecta en <= EXPORT_CANCEL_POLL_SECONDS y lo marca cancelled
        jlog(level="info", event="export_cancel_requested", job_id=job_id,
             worker_id=job.get("worker_id"), status="running")
        return JSONResponse(status_code=202, content={"job_id": job_id, "status": "cancelling"})
    jlog(level="info", event="export_cancelled", job_id=job_id, worker_id=job.get("worker_id"),
         status="cancelled")
    return {"job_id": job_id, "status": "cancelled"}
