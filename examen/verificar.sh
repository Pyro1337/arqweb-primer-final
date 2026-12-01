#!/usr/bin/env bash
# Lee los reportes JUnit de resultados/ y escribe resultados/verificacion.json
# con un objeto por requisito: {"id": "R2", "resultado": "pasa|falla", "detalle": "..."}
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p resultados

python3 - <<'PY'
import glob
import json
import re
import xml.etree.ElementTree as ET

# cada requisito se verifica con las pruebas cuyo nombre lleva su marca (unitarias y e2e)
REQS = {
    "R1": ("t1", "Idempotency-Key en POST /v2/exports por el gateway (mismo job_id / 422)"),
    "R2": ("t2", "3 workers en paralelo, ningun trabajo tomado ni completado dos veces"),
    "R3": ("t3", "trabajo de un worker muerto retomado por otro en <= 30 s"),
    "R4": ("t4", "DELETE: queued -> cancelled, running -> cancelled en <= 2 s sin archivo, done -> 409"),
    "R5": ("r5", "export_queue_depth, export_job_duration_seconds y logs con worker_id/job_id"),
}

cases = []
for path in sorted(glob.glob("resultados/*.xml")):
    origin = path.split("/")[-1].removesuffix(".xml")
    for case in ET.parse(path).getroot().iter("testcase"):
        failed = case.find("failure") is not None or case.find("error") is not None
        skipped = case.find("skipped") is not None
        cases.append((origin, case.get("name", ""), failed, skipped))

result = []
for rid, (mark, description) in REQS.items():
    pattern = re.compile(rf"(^|_){mark}(_|$)")
    mine = [c for c in cases if pattern.search(c[1])]
    ran = [c for c in mine if not c[3]]
    failed = [c for c in ran if c[2]]
    ok = bool(ran) and not failed
    detail = f"{description}. {len(ran) - len(failed)}/{len(ran)} pruebas OK"
    if failed:
        detail += "; fallaron: " + ", ".join(f"{o}:{n}" for o, n, *_ in failed)
    if not ran:
        detail += "; sin pruebas ejecutadas"
    origins = sorted({c[0] for c in ran})
    if origins:
        detail += " (" + ", ".join(origins) + ")"
    result.append({"id": rid, "resultado": "pasa" if ok else "falla", "detalle": detail})

with open("resultados/verificacion.json", "w", encoding="utf-8") as fh:
    json.dump(result, fh, ensure_ascii=False, indent=2)
print(json.dumps(result, ensure_ascii=False, indent=2))
PY
