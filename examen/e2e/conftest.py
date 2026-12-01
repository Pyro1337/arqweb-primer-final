import json
import os
import subprocess
import time
from pathlib import Path

import httpx
import pytest

COMPOSE_FILE = Path(__file__).with_name("docker-compose.yml")
PROJECT = os.getenv("E2E_PROJECT", "examen-d")
BASE_URL = os.getenv("E2E_BASE_URL", "https://127.0.0.1:18443")
METRICS_URL = os.getenv("E2E_METRICS_URL", "http://127.0.0.1:18004/metrics")
MINIO_ENDPOINT = os.getenv("E2E_MINIO", "127.0.0.1:19000")


def compose(*args, check=True):
    cmd = ["docker", "compose", "-p", PROJECT, "-f", str(COMPOSE_FILE), *args]
    return subprocess.run(cmd, check=check, capture_output=True, text=True, timeout=120)


def redis_list(key):
    out = compose("exec", "-T", "export-redis", "redis-cli", "--raw", "LRANGE", key, "0", "-1").stdout
    return [line for line in out.splitlines() if line.strip()]


def wait_for(predicate, timeout, step=0.1):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(step)
    return predicate()


class Gateway:
    """Cliente HTTPS contra el gateway. Reintenta los 429 del rate limit (10 r/s)."""

    def __init__(self):
        self.http = httpx.Client(base_url=BASE_URL, verify=False, timeout=10,
                                 headers={"Host": "api.equipo01.arqweb.test"})

    def request(self, method, path, **kwargs):
        for _ in range(100):
            response = self.http.request(method, path, **kwargs)
            if response.status_code != 429:
                return response
            time.sleep(0.15)
        return response

    def create(self, body=None, key=None):
        headers = {"Idempotency-Key": key} if key else {}
        return self.request("POST", "/v2/exports", json=body or {"repo": "equipo/demo", "format": "csv"},
                            headers=headers)

    def job(self, job_id):
        return self.request("GET", f"/v2/exports/{job_id}").json()

    def status(self, job_id):
        return self.job(job_id).get("status")


@pytest.fixture(scope="session")
def gw():
    client = Gateway()
    assert wait_for(lambda: client.request("GET", "/v2/exports/job-00000000").status_code == 404, 60, 1), \
        "el gateway no llega a export-svc"
    return client


@pytest.fixture(scope="session")
def storage():
    from minio import Minio
    return Minio(MINIO_ENDPOINT, access_key="minioadmin", secret_key="minioadmin123",
                 secure=False, region="us-east-1")


def objects_for(storage, job_id):
    if not storage.bucket_exists("exports"):
        return []
    return [o.object_name for o in storage.list_objects("exports", prefix=job_id + "/", recursive=True)]


def worker_logs():
    out = compose("logs", "--no-color", "--no-log-prefix", "export-worker").stdout
    events = []
    for line in out.splitlines():
        line = line.strip()
        if line.startswith("{"):
            try:
                events.append(json.loads(line))
            except ValueError:
                pass
    return events
