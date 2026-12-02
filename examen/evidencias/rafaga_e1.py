"""E1 Variante D: rafaga de exportaciones por el gateway real y medicion.

Se corre en VM-2 (necesita el CLI de docker para `docker stats` y para matar un worker):

  python3 rafaga_e1.py --jobs 60 --label 1-worker
  python3 rafaga_e1.py --jobs 60 --label 3-workers
  python3 rafaga_e1.py --jobs 60 --label 3-workers-kill --kill-after 8

Solo biblioteca estandar. Respeta el rate limit del gateway (reintenta los 429).
"""
import argparse
import json
import random
import socket
import ssl
import statistics
import subprocess
import threading
import time
import urllib.error
import urllib.request

PROJECT = "deploy"  # nombre del proyecto compose en VM-2 (~/cna/deploy)


def percentile(values, p):
    if not values:
        return None
    values = sorted(values)
    k = (len(values) - 1) * p / 100
    lo, hi = int(k), min(int(k) + 1, len(values) - 1)
    return values[lo] + (values[hi] - values[lo]) * (k - lo)


class Gateway:
    def __init__(self, ip, host):
        self.base = f"https://{ip}"
        self.host = host
        self.ctx = ssl.create_default_context()
        self.ctx.check_hostname = False
        self.ctx.verify_mode = ssl.CERT_NONE  # certificado autofirmado del TP (doble SAN)
        self.rejected_429 = 0

        self.retried_5xx = 0
        self.replayed = 0

    def call(self, method, path, body=None, key=None):
        """429 se reintenta siempre. 502/503/504 o timeout solo si hay Idempotency-Key:
        con la clave, repetir el POST no puede duplicar el trabajo (R1)."""
        data = json.dumps(body).encode() if body is not None else None
        headers = {"Host": self.host, "Content-Type": "application/json"}
        if key:
            headers["Idempotency-Key"] = key
        for _ in range(200):
            req = urllib.request.Request(self.base + path, data=data, method=method, headers=headers)
            try:
                with urllib.request.urlopen(req, context=self.ctx, timeout=10) as resp:
                    if resp.headers.get("Idempotent-Replayed") == "true":
                        self.replayed += 1
                    return resp.status, json.loads(resp.read() or b"{}")
            except urllib.error.HTTPError as err:
                if err.code == 429:
                    self.rejected_429 += 1
                    time.sleep(0.15)
                    continue
                if err.code in (502, 503, 504) and key:
                    self.retried_5xx += 1
                    time.sleep(1)
                    continue
                return err.code, json.loads(err.read() or b"{}")
            except (TimeoutError, urllib.error.URLError):
                if not key:
                    raise
                self.retried_5xx += 1
                time.sleep(1)
        raise RuntimeError("el gateway no respondio tras los reintentos")


def local_status(job_id, api="http://127.0.0.1:8004"):
    # el seguimiento va directo a export-svc para no medir el rate limit del gateway
    with urllib.request.urlopen(f"{api}/v2/exports/{job_id}", timeout=10) as resp:
        return json.loads(resp.read())


def worker_containers():
    out = subprocess.run(["docker", "ps", "--filter", f"label=com.docker.compose.project={PROJECT}",
                          "--filter", "label=com.docker.compose.service=export-worker",
                          "--format", "{{.Names}}"], capture_output=True, text=True, check=True)
    return sorted(out.stdout.split())


class StatsSampler(threading.Thread):
    """docker stats cada ~2 s de export-svc, workers y redis mientras dura la rafaga."""

    def __init__(self):
        super().__init__(daemon=True)
        self.stop = threading.Event()
        self.samples = {}

    def run(self):
        while not self.stop.is_set():
            names = worker_containers() + [f"{PROJECT}-export-svc-1", f"{PROJECT}-export-redis-1"]
            out = subprocess.run(["docker", "stats", "--no-stream", "--format",
                                  "{{.Name}};{{.CPUPerc}};{{.MemUsage}}", *names],
                                 capture_output=True, text=True).stdout
            for line in out.splitlines():
                try:
                    name, cpu, mem = line.split(";")
                    mem_mib = parse_mem(mem.split("/")[0].strip())
                    self.samples.setdefault(name, []).append((float(cpu.rstrip("%")), mem_mib))
                except ValueError:
                    continue
            self.stop.wait(5)


def parse_mem(text):
    units = {"KiB": 1 / 1024, "MiB": 1, "GiB": 1024, "kB": 1 / 1000, "MB": 1, "GB": 1000, "B": 1 / 1048576}
    for unit, factor in units.items():
        if text.endswith(unit):
            return float(text[: -len(unit)]) * factor
    return float(text)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=60)
    ap.add_argument("--label", required=True)
    ap.add_argument("--gateway-ip", default="192.168.0.19")
    ap.add_argument("--host", default="api.equipo01.arqweb.test")
    ap.add_argument("--repo", default="arqweb2026/demo")
    ap.add_argument("--kill-after", type=float, default=0, help="segundos tras el inicio para matar un worker")
    ap.add_argument("--timeout", type=float, default=900)
    ap.add_argument("--out", default=None)
    args = ap.parse_args()

    gw = Gateway(args.gateway_ip, args.host)
    workers_before = worker_containers()
    print(f"[{args.label}] workers activos: {len(workers_before)} -> {workers_before}")
    sampler = StatsSampler()
    sampler.start()
    killed = None
    t0 = time.time()

    if args.kill_after:
        def killer():
            time.sleep(args.kill_after)
            nonlocal killed
            victims = worker_containers()
            killed = random.choice(victims)
            subprocess.run(["docker", "kill", killed], capture_output=True)
            print(f"[{args.label}] t+{time.time() - t0:.1f}s docker kill {killed}")
        threading.Thread(target=killer, daemon=True).start()

    ids = []
    run_id = f"{args.label}-{int(t0)}"
    for i in range(args.jobs):
        status, body = gw.call("POST", "/v2/exports", {"repo": args.repo, "format": "csv"},
                               key=f"e1-{run_id}-{i}")
        if status != 202:
            raise SystemExit(f"POST {i} devolvio {status}: {body}")
        ids.append(body["job_id"])
    submitted_in = time.time() - t0
    print(f"[{args.label}] {len(ids)} trabajos encolados en {submitted_in:.1f}s "
          f"({gw.rejected_429} respuestas 429 y {gw.retried_5xx} 5xx/timeouts reintentados, "
          f"{gw.replayed} respuestas reusadas por Idempotency-Key)")

    final = {}
    pending = list(ids)
    while pending and time.time() - t0 < args.timeout:
        still = []
        for job_id in pending:
            job = local_status(job_id)
            if job.get("status") in ("done", "failed", "cancelled"):
                final[job_id] = job
            else:
                still.append(job_id)
        pending = still
        if pending:
            time.sleep(2)
    elapsed = time.time() - t0
    sampler.stop.set()
    sampler.join(timeout=5)

    jobs = list(final.values())
    done = [j for j in jobs if j["status"] == "done"]
    processing = [j["finished_at"] - j["started_at"] for j in done if j.get("started_at")]
    end_to_end = [j["finished_at"] - j["created_at"] for j in done if j.get("created_at")]
    per_worker = {}
    for j in done:
        per_worker[j["worker_id"]] = per_worker.get(j["worker_id"], 0) + 1
    reclaimed = [j["job_id"] for j in jobs if len(j.get("history", [])) > 1]
    first_done = min((j["finished_at"] for j in done), default=t0)
    last_done = max((j["finished_at"] for j in done), default=t0)

    # duplicados segun los registros de Redis (toma y finalizacion de cada trabajo)
    def redis_list(key):
        out = subprocess.run(["docker", "exec", f"{PROJECT}-export-redis-1", "redis-cli", "--raw",
                              "LRANGE", key, "0", "-1"], capture_output=True, text=True).stdout
        return [l.split() for l in out.splitlines() if l.strip()]
    mine = set(ids)
    completions = [c for c in redis_list("exports:completions") if c and c[0] in mine]
    takes = [t for t in redis_list("exports:takes") if t and t[0] in mine]
    completed_ids = [c[0] for c in completions]

    stats = {name: {"cpu_avg_pct": round(statistics.mean(c for c, _ in s), 1),
                    "cpu_max_pct": round(max(c for c, _ in s), 1),
                    "mem_max_mib": round(max(m for _, m in s), 1)}
             for name, s in sorted(sampler.samples.items()) if s}

    report = {
        "label": args.label,
        "observer": f"{subprocess.run(['whoami'], capture_output=True, text=True).stdout.strip()}@{socket.gethostname()}",
        "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t0)),
        "workers_al_inicio": len(workers_before),
        "worker_matado": killed,
        "trabajos": args.jobs,
        "done": len(done),
        "failed": sum(j["status"] == "failed" for j in jobs),
        "sin_terminar": len(pending),
        "encolado_seg": round(submitted_in, 1),
        "rate_limit_429_reintentados": gw.rejected_429,
        "post_5xx_o_timeout_reintentados": gw.retried_5xx,
        "post_reusados_por_idempotency_key": gw.replayed,
        "job_ids_distintos": len(set(ids)),
        "duracion_total_seg": round(elapsed, 1),
        "trabajos_por_minuto": round(len(done) * 60 / (last_done - t0), 1) if done else 0,
        "procesamiento_p50_seg": round(percentile(processing, 50), 2) if processing else None,
        "procesamiento_p95_seg": round(percentile(processing, 95), 2) if processing else None,
        "extremo_a_extremo_p50_seg": round(percentile(end_to_end, 50), 2) if end_to_end else None,
        "extremo_a_extremo_p95_seg": round(percentile(end_to_end, 95), 2) if end_to_end else None,
        "primer_done_seg": round(first_done - t0, 1),
        "completados_por_worker": per_worker,
        "trabajos_reclamados_tras_caida": reclaimed,
        "tomas_registradas": len(takes),
        "finalizaciones_registradas": len(completions),
        "duplicados_completados": len(completed_ids) - len(set(completed_ids)),
        "docker_stats": stats,
    }
    text = json.dumps(report, indent=2, ensure_ascii=False)
    print(text)
    if args.out:
        with open(args.out, "w", encoding="utf-8") as fh:
            fh.write(text + "\n")
    ok = report["done"] == args.jobs and report["duplicados_completados"] == 0 and not pending
    raise SystemExit(0 if ok else 1)


if __name__ == "__main__":
    main()
