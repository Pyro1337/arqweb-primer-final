"""Examen final - Variante D. Pruebas de componente con Redis real (fixture `broker`).

T1 idempotencia, T2 tres workers sin duplicados, T3 retoma de un worker muerto,
T4 cancelacion, y R5 metricas/logs. Las mismas pruebas se repiten de punta a punta
por el gateway en examen/e2e.
"""
import json
import threading
import time

import httpx
import pytest
import redis
from fastapi.testclient import TestClient

import app as api
import queue_helpers as qh
import worker
from test_worker_recovery import UnitStore, broker  # noqa: F401 (fixture)


def api_client(broker, monkeypatch):
    from redis.asyncio import Redis as AsyncRedis
    path = broker.connection_pool.connection_kwargs["path"]
    monkeypatch.setattr(api.redis, "from_url", lambda *a, **k: AsyncRedis(
        unix_socket_path=path, decode_responses=True, socket_timeout=2))
    return TestClient(api.app)


def new_connection(broker):
    return redis.Redis(unix_socket_path=broker.connection_pool.connection_kwargs["path"],
                       decode_responses=True, socket_timeout=2)


class ThreadSafeStore(UnitStore):
    def __init__(self):
        super().__init__()
        self.removed = []
        self.lock = threading.Lock()

    def put_object(self, bucket, name, data, **kwargs):
        with self.lock:
            super().put_object(bucket, name, data, **kwargs)

    def remove_object(self, bucket, name):
        with self.lock:
            self.removed.append(name)
            self.objects.pop(name, None)


def wait_for(predicate, timeout, step=0.05):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(step)
    return predicate()


# ---------------------------------------------------------------- T1 (R1)

def test_t1_misma_clave_mismo_cuerpo_mismo_job(broker, monkeypatch):
    body = {"repo": "team/repo", "format": "csv"}
    with api_client(broker, monkeypatch) as client:
        first = client.post("/v2/exports", json=body, headers={"Idempotency-Key": "k-123"})
        second = client.post("/v2/exports", json=body, headers={"Idempotency-Key": "k-123"})
        assert first.status_code == 202 and second.status_code == 202
        assert first.json()["job_id"] == second.json()["job_id"]
        assert second.headers.get("Idempotent-Replayed") == "true"
        assert broker.xlen(qh.STREAM) == 1, "la repeticion no debe encolar otro trabajo"
        ttl = broker.ttl("idem:k-123")
        assert 0 < ttl <= 24 * 3600


def test_t1_misma_clave_otro_cuerpo_da_422(broker, monkeypatch):
    with api_client(broker, monkeypatch) as client:
        first = client.post("/v2/exports", json={"repo": "team/repo", "format": "csv"},
                            headers={"Idempotency-Key": "k-456"})
        other = client.post("/v2/exports", json={"repo": "team/otro", "format": "csv"},
                            headers={"Idempotency-Key": "k-456"})
        assert first.status_code == 202
        assert other.status_code == 422
        assert broker.xlen(qh.STREAM) == 1


def test_t1_sin_clave_crea_trabajos_distintos(broker, monkeypatch):
    body = {"repo": "team/repo", "format": "csv"}
    with api_client(broker, monkeypatch) as client:
        a = client.post("/v2/exports", json=body).json()["job_id"]
        b = client.post("/v2/exports", json=body).json()["job_id"]
        assert a != b


# ---------------------------------------------------------------- T2 (R2)

def test_t2_tres_workers_30_trabajos_sin_duplicados(broker, monkeypatch):
    def slow_gitea(*a, **k):
        time.sleep(0.05)  # fuerza que los trabajos se solapen entre workers
        return httpx.Response(200, json=[{"number": 1, "title": "t", "state": "open", "created_at": "x"}])
    monkeypatch.setattr(worker.httpx, "get", slow_gitea)
    store = ThreadSafeStore()
    with api_client(broker, monkeypatch) as client:
        ids = [client.post("/v2/exports", json={"repo": f"team/r{i}", "format": "csv"}).json()["job_id"]
               for i in range(30)]
    stop = threading.Event()

    def run(name):
        queue = qh.StreamQueue(new_connection(broker), consumer=name, poll_ms=20)
        while not stop.is_set():
            item = queue.next_delivery()
            if item:
                worker.handle_delivery(queue, store, *item, public_client=store)

    threads = [threading.Thread(target=run, args=(f"w{i}",), daemon=True) for i in range(3)]
    for t in threads:
        t.start()
    done = wait_for(lambda: all(json.loads(broker.get("job:" + j))["status"] == "done" for j in ids), 20)
    stop.set()
    for t in threads:
        t.join(timeout=3)
    assert done, "los 30 trabajos deben terminar en done"
    takes = broker.lrange(qh.TAKES, 0, -1)
    completions = broker.lrange(qh.COMPLETIONS, 0, -1)
    taken_ids = [line.split()[0] for line in takes]
    assert sorted(taken_ids) == sorted(ids), "cada trabajo se toma exactamente una vez"
    assert sorted(line.split()[0] for line in completions) == sorted(ids)
    workers_used = {line.split()[1] for line in completions}
    assert len(workers_used) >= 2, "el trabajo debe repartirse entre workers en paralelo"
    assert len(store.objects) == 30


# ---------------------------------------------------------------- T3 (R3)

def test_t3_default_de_reclamo_dentro_de_30s():
    assert qh.CLAIM_IDLE_MS <= 30000


def test_t3_trabajo_de_worker_muerto_lo_termina_otro(broker, monkeypatch):
    monkeypatch.setattr(worker.httpx, "get", lambda *a, **k: httpx.Response(200, json=[]))
    with api_client(broker, monkeypatch) as client:
        job_id = client.post("/v2/exports", json={"repo": "team/repo", "format": "csv"}).json()["job_id"]
        dead = qh.StreamQueue(new_connection(broker), consumer="muerto", claim_idle_ms=300, poll_ms=10)
        message_id, fields = dead.next_delivery()
        assert dead.begin(message_id, fields)["status"] == "running"
        # "muerto" nunca renueva ni termina: simula el contenedor matado a mitad del trabajo
        alive = qh.StreamQueue(new_connection(broker), consumer="vivo", claim_idle_ms=300, poll_ms=10)
        store = UnitStore()
        started = time.monotonic()
        item = wait_for(alive.next_delivery, 5)
        assert item, "el trabajo huerfano debe ser reclamado"
        worker.handle_delivery(alive, store, *item, public_client=store)
        elapsed = time.monotonic() - started
        job = client.get("/v2/exports/" + job_id).json()
    assert job["status"] == "done"
    assert job["worker_id"] == "vivo"
    assert [h["worker_id"] for h in job["history"]] == ["muerto", "vivo"]
    assert elapsed < 5
    assert broker.lrange(qh.COMPLETIONS, 0, -1) == [f"{job_id} vivo"]


# ---------------------------------------------------------------- T4 (R4)

def test_t4_cancelar_en_queued_es_inmediato(broker, monkeypatch):
    with api_client(broker, monkeypatch) as client:
        job_id = client.post("/v2/exports", json={"repo": "team/repo", "format": "csv"}).json()["job_id"]
        response = client.delete("/v2/exports/" + job_id)
        assert response.status_code == 200
        assert client.get("/v2/exports/" + job_id).json()["status"] == "cancelled"
    queue = qh.StreamQueue(new_connection(broker), consumer="w", poll_ms=10)
    message_id, fields = queue.next_delivery()
    assert queue.begin(message_id, fields) is None, "un trabajo cancelado no se procesa"
    assert broker.xpending(qh.STREAM, qh.GROUP)["pending"] == 0


def test_t4_cancelar_en_running_en_2s_y_sin_archivo(broker, monkeypatch):
    monkeypatch.setattr(worker.httpx, "get", lambda *a, **k: httpx.Response(200, json=[]))
    monkeypatch.setattr(worker, "TEST_DELAY", 10)  # trabajo largo
    store = ThreadSafeStore()
    with api_client(broker, monkeypatch) as client:
        job_id = client.post("/v2/exports", json={"repo": "team/repo", "format": "csv"}).json()["job_id"]
        queue = qh.StreamQueue(new_connection(broker), consumer="w-cancel", poll_ms=10)
        item = queue.next_delivery()
        thread = threading.Thread(target=worker.handle_delivery, args=(queue, store, *item),
                                  kwargs={"public_client": store}, daemon=True)
        thread.start()
        assert wait_for(lambda: client.get("/v2/exports/" + job_id).json()["status"] == "running", 3)
        started = time.monotonic()
        response = client.delete("/v2/exports/" + job_id)
        assert response.status_code == 202
        cancelled = wait_for(lambda: client.get("/v2/exports/" + job_id).json()["status"] == "cancelled", 2)
        elapsed = time.monotonic() - started
        thread.join(timeout=3)
    assert cancelled and elapsed <= 2, f"cancelado en {elapsed:.2f}s"
    assert not thread.is_alive(), "el worker debe dejar de procesar"
    assert not store.objects, "un trabajo cancelado no produce archivo"
    assert broker.xpending(qh.STREAM, qh.GROUP)["pending"] == 0


def test_t4_cancelar_done_da_409_y_inexistente_404(broker, monkeypatch):
    monkeypatch.setattr(worker.httpx, "get", lambda *a, **k: httpx.Response(200, json=[]))
    with api_client(broker, monkeypatch) as client:
        job_id = client.post("/v2/exports", json={"repo": "team/repo", "format": "csv"}).json()["job_id"]
        queue = qh.StreamQueue(new_connection(broker), consumer="w", poll_ms=10)
        store = UnitStore()
        worker.handle_delivery(queue, store, *queue.next_delivery(), public_client=store)
        assert client.get("/v2/exports/" + job_id).json()["status"] == "done"
        assert client.delete("/v2/exports/" + job_id).status_code == 409
        assert client.delete("/v2/exports/job-00000000").status_code == 404


def test_t4_cancelacion_gana_la_carrera_contra_la_subida(broker, monkeypatch):
    """Si la cancelacion llega justo despues de subir el CSV, el archivo se borra."""
    monkeypatch.setattr(worker.httpx, "get", lambda *a, **k: httpx.Response(200, json=[]))
    store = ThreadSafeStore()
    with api_client(broker, monkeypatch) as client:
        job_id = client.post("/v2/exports", json={"repo": "team/repo", "format": "csv"}).json()["job_id"]
        queue = qh.StreamQueue(new_connection(broker), consumer="w", poll_ms=10)
        original_put = store.put_object

        def put_then_cancel(*a, **k):
            original_put(*a, **k)
            client.delete("/v2/exports/" + job_id)

        store.put_object = put_then_cancel
        worker.handle_delivery(queue, store, *queue.next_delivery(), public_client=store)
        assert client.get("/v2/exports/" + job_id).json()["status"] == "cancelled"
    assert not store.objects and store.removed


# ---------------------------------------------------------------- R5

def done_count(text):
    for line in text.splitlines():
        if line.startswith('export_job_duration_seconds_count{status="done"}'):
            return float(line.split()[-1])
    return 0.0


def test_r5_metricas_y_logs(broker, monkeypatch, caplog):
    monkeypatch.setattr(worker.httpx, "get", lambda *a, **k: httpx.Response(200, json=[]))
    caplog.set_level("INFO")
    with api_client(broker, monkeypatch) as client:
        for _ in range(3):
            client.post("/v2/exports", json={"repo": "team/repo", "format": "csv"})
        before = client.get("/metrics").text
        assert "export_queue_depth 3.0" in before
        queue = qh.StreamQueue(new_connection(broker), consumer="w-metricas", poll_ms=10)
        store = UnitStore()
        worker.handle_delivery(queue, store, *queue.next_delivery(), public_client=store)
        after = client.get("/metrics").text
    assert "export_queue_depth 2.0" in after
    assert done_count(after) == done_count(before) + 1
    events = [json.loads(r.getMessage()) for r in caplog.records if r.getMessage().startswith("{")]
    state = [e for e in events if e.get("event") in ("export_started", "export_done")]
    assert len(state) == 2
    assert all(e["worker_id"] == "w-metricas" and e["job_id"].startswith("job-") for e in state)
