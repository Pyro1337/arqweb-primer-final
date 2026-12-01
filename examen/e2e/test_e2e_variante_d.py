"""E2E Variante D por el gateway HTTPS. Orden: T1, T2, R5, T4, T3 (T3 mata un worker).

Valores configurables por entorno para correrlo con otras cantidades/tiempos:
E2E_JOBS (30), E2E_WORKERS (3), E2E_CANCEL_LIMIT (2 s), E2E_RECLAIM_LIMIT (30 s).
"""
import os
import re
import subprocess
import time
import uuid

from conftest import compose, objects_for, redis_list, wait_for, worker_logs

JOBS = int(os.getenv("E2E_JOBS", "30"))
WORKERS = int(os.getenv("E2E_WORKERS", "3"))
CANCEL_LIMIT = float(os.getenv("E2E_CANCEL_LIMIT", "2"))
RECLAIM_LIMIT = float(os.getenv("E2E_RECLAIM_LIMIT", "30"))
JOB_DELAY = float(os.getenv("EXPORT_WORKER_TEST_DELAY", "3"))


# ------------------------------------------------------------------ T1 (R1)

def test_t1_idempotency_key_mismo_job_y_422(gw):
    key = "e2e-" + uuid.uuid4().hex
    body = {"repo": "equipo/demo", "format": "csv"}
    first = gw.create(body, key)
    second = gw.create(body, key)
    assert first.status_code == 202 and second.status_code == 202
    assert first.json()["job_id"] == second.json()["job_id"]
    conflict = gw.create({"repo": "equipo/otro", "format": "csv"}, key)
    assert conflict.status_code == 422
    assert conflict.json()["job_id"] == first.json()["job_id"]
    # sin clave se crean trabajos distintos
    assert gw.create(body).json()["job_id"] != gw.create(body).json()["job_id"]


# ------------------------------------------------------------------ T2 (R2)

def test_t2_trabajos_en_paralelo_sin_duplicados(gw):
    ids = []
    for i in range(JOBS):
        response = gw.create({"repo": f"equipo/repo{i}", "format": "csv"})
        assert response.status_code == 202
        ids.append(response.json()["job_id"])
    budget = JOBS * (JOB_DELAY + 1) / WORKERS * 2 + 30
    pending = set(ids)

    def all_done():
        for j in list(pending):
            if gw.status(j) == "done":
                pending.discard(j)
            else:
                break  # los primeros en encolarse terminan antes; no hace falta seguir
        return not pending

    assert wait_for(all_done, budget, 1), f"quedaron sin terminar: {sorted(pending)[:5]}"
    jobs = [gw.job(j) for j in ids]
    takes = [line.split() for line in redis_list("exports:takes") if line.split()[0] in ids]
    completions = [line.split() for line in redis_list("exports:completions") if line.split()[0] in ids]
    assert sorted(t[0] for t in takes) == sorted(ids), "cada trabajo se toma una sola vez"
    assert sorted(c[0] for c in completions) == sorted(ids), "cada trabajo se completa una sola vez"
    assert all(len(j["history"]) == 1 for j in jobs)
    workers = {c[1] for c in completions}
    assert len(workers) == WORKERS, f"deben participar los {WORKERS} workers, participaron {workers}"
    # en paralelo: hay trabajos de workers distintos con intervalos que se solapan
    spans = sorted((j["started_at"], j["finished_at"], j["worker_id"]) for j in jobs)
    overlap = any(a[1] > b[0] and a[2] != b[2] for a, b in zip(spans, spans[1:]))
    assert overlap, "los workers deben procesar al mismo tiempo"
    # un trabajo a la vez por worker: los intervalos de un mismo worker no se solapan
    for w in workers:
        own = sorted((s, f) for s, f, wid in spans if wid == w)
        assert all(prev[1] <= nxt[0] + 0.01 for prev, nxt in zip(own, own[1:]))


# ------------------------------------------------------------------ R5

def test_r5_metricas_y_logs_con_worker_id_y_job_id():
    import httpx
    from conftest import METRICS_URL
    text = httpx.get(METRICS_URL, timeout=5).text
    assert re.search(r"^export_queue_depth \d", text, re.M)
    assert re.search(r'^export_job_duration_seconds_bucket\{le="[^"]+",status="done"\}', text, re.M)
    count = re.search(r'^export_job_duration_seconds_count\{status="done"\} ([0-9.]+)', text, re.M)
    assert count and float(count.group(1)) >= 1
    states = [e for e in worker_logs() if e.get("event", "").startswith("export_")]
    assert states, "los workers deben loguear cambios de estado en JSON"
    assert all(e.get("worker_id") and e.get("job_id") for e in states)


# ------------------------------------------------------------------ T4 (R4)

def test_t4_cancelar_en_queued(gw, storage):
    compose("pause", "export-worker")
    try:
        job_id = gw.create().json()["job_id"]
        response = gw.request("DELETE", f"/v2/exports/{job_id}")
        assert response.status_code == 200
        assert gw.status(job_id) == "cancelled"
    finally:
        compose("unpause", "export-worker")
    time.sleep(JOB_DELAY + 2)
    job = gw.job(job_id)
    assert job["status"] == "cancelled" and not job.get("history"), "nunca debe llegar a ejecutarse"
    assert objects_for(storage, job_id) == []


def test_t4_cancelar_en_running_sin_archivo(gw, storage):
    job_id = gw.create().json()["job_id"]
    assert wait_for(lambda: gw.status(job_id) == "running", 30), "el trabajo debe empezar"
    started = time.monotonic()
    response = gw.request("DELETE", f"/v2/exports/{job_id}")
    assert response.status_code == 202
    assert wait_for(lambda: gw.status(job_id) == "cancelled", CANCEL_LIMIT + 1, 0.05)
    elapsed = time.monotonic() - started
    assert elapsed <= CANCEL_LIMIT, f"cancelado en {elapsed:.2f}s (limite {CANCEL_LIMIT}s)"
    time.sleep(JOB_DELAY + 1)  # aunque el worker hubiese seguido, no debe aparecer archivo
    assert gw.status(job_id) == "cancelled"
    assert objects_for(storage, job_id) == []


def test_t4_cancelar_done_da_409(gw):
    job_id = gw.create().json()["job_id"]
    assert wait_for(lambda: gw.status(job_id) == "done", JOB_DELAY * 3 + 30, 0.5)
    assert gw.request("DELETE", f"/v2/exports/{job_id}").status_code == 409


# ------------------------------------------------------------------ T3 (R3)

def worker_container(worker_id):
    hostname = worker_id.rsplit("-", 1)[0]
    ids = subprocess.run(["docker", "ps", "-q", "--no-trunc",
                          "--filter", "label=com.docker.compose.project=examen-d",
                          "--filter", "label=com.docker.compose.service=export-worker"],
                         capture_output=True, text=True, check=True).stdout.split()
    return next(cid for cid in ids if cid.startswith(hostname))


def test_t3_worker_muerto_otro_lo_completa(gw):
    job_id = gw.create().json()["job_id"]
    assert wait_for(lambda: gw.status(job_id) == "running", 30)
    victim = gw.job(job_id)["worker_id"]
    subprocess.run(["docker", "kill", worker_container(victim)], check=True, capture_output=True)
    killed_at = time.time()
    assert wait_for(lambda: gw.status(job_id) == "done", RECLAIM_LIMIT + JOB_DELAY + 5, 0.5)
    job = gw.job(job_id)
    owners = [h["worker_id"] for h in job["history"]]
    assert owners[0] == victim and owners[-1] != victim, "lo debe completar otro worker"
    retaken_after = job["history"][-1]["at"] - killed_at
    assert retaken_after <= RECLAIM_LIMIT, f"otro worker lo retomo a los {retaken_after:.1f}s"
    assert job["status"] != "running"
    completions = [line for line in redis_list("exports:completions") if line.startswith(job_id + " ")]
    assert len(completions) == 1, "se completa una sola vez"
