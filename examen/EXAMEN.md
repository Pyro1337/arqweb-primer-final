# Primer Final — Arquitectura WEB 2026

| | |
|---|---|
| **Estudiante** | Ivan Sanchez (GitHub `Pyro1337`) |
| **Equipo de origen** | Equipo 01 — TP Integrador II (`Pyro1337/tp-arqweb-integrador-II`) |
| **Variante** | **D — Escalado y control del procesamiento de exportaciones** |
| **Commit base** | `acce1b9d7baa35bac9250367d99110b7df526430` (último commit de `main` del TP II antes de T0, 16/11/2026) |
| **Rama** | `Primer-Final-CNA` · etiqueta final `examen-final` |

## Qué se hizo

`export-svc` pasa de "un worker que no se puede controlar" a varias réplicas que compiten por los
trabajos sin duplicarlos, toleran la caída de una de ellas y permiten cancelar. Todo el cambio
está en `cna/services/export-svc` (API, worker y protocolo Redis); no se tocó el monolito.

| Req | Qué | Dónde |
|---|---|---|
| R1 | `Idempotency-Key` en `POST /v2/exports` (24 h, SHA-256 del cuerpo, 422 si cambia el cuerpo) | `app.py`, `CREATE_JOB_IDEM` en `queue_helpers.py` |
| R2 | 3 workers con Redis Streams + consumer group; registro de tomas y finalizaciones | `queue_helpers.py` (`BEGIN_JOB`, `exports:takes`, `exports:completions`) |
| R3 | Lease renovado cada 0,5 s; reclamo con `XAUTOCLAIM` a los 15 s; máximo 3 intentos | `EXPORT_CLAIM_IDLE_MS`, `RENEW_JOB`, `worker.py` |
| R4 | `DELETE /v2/exports/{id}`: queued → cancelled (200), running → cancelled en ≤ 0,5 s sin archivo (202), done/failed → 409, inexistente → 404 | `CANCEL_JOB`, `RENEW_JOB`, `FINISH_JOB`, `worker.py` |
| R5 | `export_queue_depth`, histograma `export_job_duration_seconds{status}`; logs JSON con `worker_id` y `job_id` en cada cambio de estado | `app.py` (`/metrics`), `worker.py` (`state_log`) |

Diseño: [ADR-011](adr/ADR-011-coordinacion-workers-competidores.md) · Contrato:
[export-svc.openapi.yaml](contratos/export-svc.openapi.yaml) (v2.1.0) · Secuencia:
[cancelacion-running.mmd](diagramas/cancelacion-running.mmd).

## Cómo ejecutar

Requisitos: Docker con Compose v2, `make`, `openssl`, `python3` con `venv`.

```bash
make examen-test        # unitarias + contrato (Redis real dentro de un contenedor) -> resultados/unit.xml
make examen-e2e         # T1-T4 por el gateway TLS con 3 workers                -> resultados/e2e.xml
bash examen/verificar.sh  # -> resultados/verificacion.json (un objeto por requisito)
```

El e2e levanta `examen/e2e/docker-compose.yml`: Nginx (misma política que el gateway real: TLS 1.3,
10 r/s burst 20, 429), `export-svc`, N workers, Redis con AOF, MinIO y un stub de Gitea
(`examen/stubs/gitea`) que responde `GET /api/v1/repos/{owner}/{repo}/issues` igual que el real.
Las cantidades y los límites se cambian por entorno:

```bash
make examen-e2e WORKERS=4
E2E_JOBS=50 E2E_CANCEL_LIMIT=1.5 EXPORT_WORKER_TEST_DELAY=4 make examen-e2e
```

`EXPORT_WORKER_TEST_DELAY` (ya existía en el TP II para las pruebas de caos) hace que cada trabajo
dure unos segundos, para poder cancelarlo o matar al worker mientras está en `running`.

| Prueba | Archivo | Qué verifica |
|---|---|---|
| T1 | `test_t1_*` | misma clave + mismo cuerpo → mismo `job_id`; cuerpo distinto → 422 |
| T2 | `test_t2_*` | 30 trabajos con 3 workers: todos `done`, cada uno tomado y completado una vez, los 3 workers participan, hay solapamiento entre workers y nunca dos trabajos a la vez en el mismo worker |
| T3 | `test_t3_*` | `docker kill` del worker que tiene un trabajo en `running`: otro lo retoma en ≤ 30 s y lo completa una sola vez |
| T4 | `test_t4_*` | cancelar en `queued` (workers pausados), en `running` (≤ 2 s y sin objeto en MinIO) y en `done` (409) |
| R5 | `test_r5_*` | las dos métricas en `/metrics` y los logs con `worker_id`/`job_id` |

## Decisiones tomadas

- Se partió de la cola con Redis Streams que dejó José Ascurra en el commit base, en vez de la
  nuestra con listas, porque la nuestra ejecutaba dos veces los trabajos de más de 15 s (detalle
  en el ADR-011). Antes de construir encima corrí sus 41 tests contra un Redis real: pasaron todos.
- El tiempo de reclamo bajó de 60 s a 15 s: con el límite de R3 (30 s) queda margen para el
  arranque del trabajo.
- La cancelación la resuelve el hilo que ya renovaba el lease, consultando cada 0,5 s, en lugar de
  un canal nuevo (pub/sub). Es más simple y el límite de 2 s sobra.
- Las duraciones las calcula Redis (`TIME`) dentro del script que cierra el trabajo, así se
  registran una sola vez aunque haya reintentos o reclamos.
- `pdf` se sigue aceptando en la API (contrato 2.0.0) pero el worker lo marca `failed`
  (`unsupported_format`), como ya hacía.

## Limitaciones conocidas

- Entrega **al menos una vez**: tras la caída de un worker el trabajo se reinicia y la llamada a
  Gitea se repite. Se completa una sola vez, pero puede quedar un CSV huérfano del intento muerto.
- Cancelar no interrumpe una llamada HTTP a Gitea que ya está en curso: el estado pasa a
  `cancelled` en ≤ 0,5 s igual, y el resultado se descarta cuando vuelve.
- `export_job_duration_seconds` se alimenta desde Redis en cada scrape de la API: es correcto con
  una sola réplica de la API.
- Redis es punto único para la cola y el estado (standalone, AOF `everysec`).
- La idempotencia compara el cuerpo después de aplicar los valores por defecto (por ejemplo,
  `scope`): un cuerpo sin `scope` y otro con `scope: "activity"` cuentan como el mismo.
- **Un 503 del gateway no garantiza que el trabajo no se haya creado.** Con la VM saturada, Nginx
  corta a los 5 s, pero `export-svc` puede terminar de encolar después (pasó en la VM: 32 s más
  tarde, `EX-D-E1-6`). Un cliente que reintenta **sin** `Idempotency-Key` puede generar un
  duplicado. Con la clave es seguro, y por eso el script de E1 la usa siempre.
- **El watchdog del TP II reinicia cualquier contenedor `exited`**, incluso los detenidos a
  propósito, y puede chocar con un `--scale` hacia abajo. Para medir se usó `docker pause`. No se
  cambió en este examen porque es parte de la infraestructura del TP II.
- La VM tiene 1 vCPU. Con trabajos cortos, más workers no suman y compiten entre sí: el beneficio
  del escalado se ve cuando el procesamiento domina, que es lo que muestra la carga simulada.

## Evidencia operativa (Parte 4)

Resumen completo, tablas y lectura en [EX-D-E1-resumen.md](evidencias/EX-D-E1-resumen.md).
Ráfagas de 60 exportaciones por el gateway real de la VM, con el script
`evidencias/rafaga_e1.py`.

| Corrida (60 trabajos) | Workers | Trabajos/min | Procesamiento p50/p95 | Extremo a extremo p95 | Duplicados |
|---|---|---|---|---|---|
| Carga real (~40 ms/trabajo) | 1 | 792 | 0,04 / 0,25 s | 0,93 s | 0 |
| Carga real | 3 | 514 | 0,28 / 1,01 s | 3,51 s | 0 |
| Carga simulada (2 s/trabajo) | 1 | 25,8 | 2,06 / 3,04 s | 129,6 s | 0 |
| Carga simulada | 3 | 72,1 | 2,05 / 3,59 s | 44,2 s | 0 |
| **Falla**: `docker kill` de un worker a los 10 s | 3 | 71,4 | 2,04 / 2,31 s | 44,4 s | **0** |

- **Medición:** con trabajos de 2 s, 3 workers dan ×2,8 de throughput. Con los trabajos reales,
  que son muy cortos, el cuello de botella es el rate limit del gateway y 3 workers en 1 vCPU
  rinden menos que 1. La comparación con el TP II (F7-C2) y el `docker stats` de cada corrida
  están en el resumen.
- **Escenario de falla:** el trabajo que tenía el worker muerto lo reclamó otro **14,9 s después
  del kill** (límite 30 s) y terminó una sola vez. Los 60 trabajos terminaron `done` en el mismo
  tiempo que sin falla.

| Archivo | Contenido |
|---|---|
| `EX-D-E1-0-entorno.txt` | VM (1 vCPU, 1,6 GB), contenedores, observabilidad pausada |
| `EX-D-E1-1..4-*.txt` | las 4 corridas de medición, con prompt `arqweb2026@cna-node1` |
| `EX-D-E1-5-falla-kill-worker.txt` | escenario de falla |
| `EX-D-E1-6-hallazgo-timeout-gateway.txt` | 503 del gateway con el trabajo creado igual (ver limitaciones) |
| `datos/EX-D-E1-*.json` | números completos de cada corrida |
| `capturas/EX-D-E1-cap1..4-*.png` | capturas de pantalla de las transcripciones (entorno, 1 worker, 3 workers, falla) |
| `capturas/EX-D-E1-cap5-workers-metricas.png` | 3 workers corriendo y las dos métricas de R5 en `/metrics` |
| `capturas/EX-D-E1-cap6-sin-duplicados.png` | registro de finalizaciones en Redis: 572 finalizaciones, 572 trabajos distintos, 0 duplicados |
| `capturas/EX-D-E1-cap7-timeout-gateway.png` | el `upstream timed out` del gateway en VM-1 |
