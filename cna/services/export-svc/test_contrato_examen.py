"""El contrato examen/contratos/export-svc.openapi.yaml debe coincidir con lo que expone el codigo."""
from pathlib import Path

import yaml

import app as api

CONTRACT = Path(__file__).resolve().parents[3] / "examen" / "contratos" / "export-svc.openapi.yaml"
IGNORED = {"422", "429"}  # 422 de validacion lo agrega FastAPI solo; 429 lo responde el gateway


def load():
    contract = yaml.safe_load(CONTRACT.read_text(encoding="utf-8"))
    return contract, api.app.openapi()


def test_contrato_y_codigo_tienen_las_mismas_operaciones():
    contract, code = load()
    for path, item in contract["paths"].items():
        real = code["paths"].get("/v2" + path)
        assert real, f"{path} no existe en el codigo"
        methods = {m for m in item if m in ("get", "post", "put", "delete", "patch")}
        assert methods <= set(real), f"{path}: metodos {methods - set(real)} no implementados"


def test_contrato_y_codigo_tienen_los_mismos_codigos():
    contract, code = load()
    for path, item in contract["paths"].items():
        for method, op in item.items():
            if method not in ("get", "post", "delete"):
                continue
            documented = set(op["responses"]) - IGNORED
            implemented = set(code["paths"]["/v2" + path][method]["responses"]) - IGNORED
            assert documented == implemented, f"{method.upper()} {path}: {documented} vs {implemented}"


def test_contrato_documenta_idempotency_key_y_422():
    contract, code = load()
    post = contract["paths"]["/exports"]["post"]
    assert "422" in post["responses"]
    params = {p["name"] for p in code["paths"]["/v2/exports"]["post"]["parameters"]}
    assert "Idempotency-Key" in params
    statuses = contract["components"]["schemas"]["ExportJob"]["properties"]["status"]["enum"]
    assert {"queued", "running", "done", "failed", "cancelled"} <= set(statuses)
