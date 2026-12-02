# EX-D-E1 — Ráfaga de 60 exportaciones en la VM (medición y escenario de falla)

**Dónde:** VM-2 `cna-node1` (1 vCPU, 1,6 GB RAM, stack completo del TP II corriendo), tráfico por el
gateway real de VM-1 (`https://api.equipo01.arqweb.test`, TLS 1.3, rate limit 10 r/s burst 20).
Exportación del repo real `admin/demo-cna` de Gitea. **Fecha:** 01/12/2026.

**Cómo:** `examen/evidencias/rafaga_e1.py` manda los 60 `POST /v2/exports` por el gateway, cada uno
con su `Idempotency-Key`, y sigue el estado de cada trabajo hasta que termina. Durante la ráfaga
toma `docker stats` cada 5 s y al final cruza los registros de Redis (`exports:takes` y
`exports:completions`) para contar duplicados. Cada corrida está transcripta con el prompt en
`EX-D-E1-1..5-*.txt`, y los números completos están en `datos/*.json`. El entorno (CPU, RAM,
contenedores) está en `EX-D-E1-0-entorno.txt`. Las herramientas de observabilidad (Grafana, Loki,
Promtail, Jaeger, Prometheus) se **pausaron** durante la medición para no competir por el único vCPU.

Se midieron dos cargas:
- **Real:** exportar los issues del repo tarda unos 40 ms.
- **Pesada simulada:** `EXPORT_WORKER_TEST_DELAY=2`, o sea 2 s por trabajo, para ver el efecto de
  escalar cuando el procesamiento domina.

## Medición: 1 worker vs 3 workers

| Corrida | Workers | Done | Trabajos/min | Procesamiento p50 / p95 | Extremo a extremo p50 / p95 | Total | CPU workers (prom.) | RAM máx. por worker | RAM máx. API |
|---|---|---|---|---|---|---|---|---|---|
| 1 · real | 1 | 60/60 | **792** | 0,04 / 0,25 s | 0,69 / 0,93 s | 4,6 s | 32,9 % | 38,5 MiB | 46,0 MiB |
| 2 · real | 3 | 60/60 | 514 | 0,28 / 1,01 s | 2,86 / 3,51 s | 8,5 s | 6,5 % (suma) | 38,7 MiB | 46,2 MiB |
| 3 · carga 2 s | 1 | 60/60 | 25,8 | 2,06 / 3,04 s | 67,0 / 129,6 s | 140,1 s | 0,8 % | 38,8 MiB | 46,2 MiB |
| 4 · carga 2 s | 3 | 60/60 | **72,1** | 2,05 / 3,59 s | 27,9 / 44,2 s | 51,9 s | 1,5 % (suma) | 38,5 MiB | 59,1 MiB |

"Procesamiento" va de que un worker toma el trabajo hasta que lo cierra. "Extremo a extremo" va del
`POST` hasta `done`, e incluye la espera en la cola. En las cuatro corridas, encolar los 60 trabajos
llevó unos 4 s: es el rate limit del gateway, con unas 20 respuestas 429 por corrida, que el script
reintenta.

**Lectura:**
- Con la carga de 2 s, pasar de 1 a 3 workers multiplica el throughput por **2,8** (25,8 → 72,1
  trabajos/min) y baja el p95 de punta a punta de 130 s a 44 s. El tiempo de procesamiento de cada
  trabajo no cambia (p50 ≈ 2,05 s), o sea que no hay contención entre workers, y el trabajo se
  reparte parejo: 20/20/20.
- Con la carga real pasa lo contrario: **3 workers rinden menos que 1** (514 contra 792 trabajos/min).
  Cada trabajo dura 40 ms, así que el cuello de botella es el gateway (10 r/s), no los workers. En
  1 vCPU, tres procesos que renuevan leases y consultan la cola compiten por la CPU y suben la
  latencia de cada uno. Escalar solo conviene cuando el procesamiento domina.
- La RAM de cada worker sigue siendo baja (≈ 38,5 MiB contra 256 MiB de límite). La CPU de los
  workers en la carga simulada es casi nula, porque la espera de 2 s es un `sleep`.

## Comparación con el TP II (F7-C2)

| | TP II (F7-C2) | Examen |
|---|---|---|
| Ráfaga | 50 trabajos, 3 workers | 60 trabajos, 1 y 3 workers |
| Gateway | rate limit subido a mano a 1000 r/s para medir | rate limit de producción (10 r/s, burst 20) |
| Encolado | ~1,4 s | ~4 s (limitado por el gateway) |
| Tiempo hasta terminar (3 workers, carga real) | < 15 s, con el sistema en reposo | 8,5 s |
| RAM por worker | 30–32 MiB | 38,5–39,8 MiB (+7 MiB: hilo de lease y scripts) |
| RAM `export-svc` | 47,7 MiB | 46–59 MiB |
| Garantía de no duplicar | No: heartbeat sin renovación, ejecutaba dos veces lo que pasaba de 15 s | Sí: 0 duplicados en todas las corridas, verificado contra los registros de Redis |

## Escenario de falla: matar un worker a mitad de la ráfaga

`EX-D-E1-5-falla-kill-worker.txt`: 3 workers, carga de 2 s, `docker kill deploy-export-worker-1`
a los **10,3 s** de empezar.

| Momento | Qué pasa |
|---|---|
| t+8,5 s | `job-b431c24c` lo toma `16833844d6f4-b5e1f2` (worker-1) |
| t+10,3 s | `docker kill deploy-export-worker-1`: el trabajo queda en `running`, sin dueño vivo |
| t+25,2 s | `d2da86d5110c-df5a18` lo reclama (`XAUTOCLAIM`): **14,9 s después del kill** (límite 30 s) |
| t+27,5 s | `job-b431c24c` termina `done` (17,2 s después del kill), `attempts: 2` |
| t+29 s | el watchdog del TP II levanta el contenedor muerto, que se registra como consumidor nuevo (`16833844d6f4-a07ce8`) y procesa 9 trabajos más |

**Resultado:** 60/60 `done`, **0 duplicados completados** (60 finalizaciones registradas para 60
trabajos distintos). Se registran 61 tomas porque el trabajo reclamado se tomó dos veces (una por
el worker muerto y otra por el que lo terminó), y su `history` muestra los dos dueños; se completó
una sola vez. El
tiempo total (51,6 s) es igual al de la corrida sin falla (51,9 s): la caída no frenó la ráfaga.
Reparto final: 24 / 23 / 4 (worker-1 antes de morir) / 9 (worker-1 reiniciado).

## Hallazgos durante la medición

1. **Un 503 del gateway no significa que el trabajo no se creó.**
   (`EX-D-E1-6-hallazgo-timeout-gateway.txt`) En el primer intento la VM estaba con carga 12 (ver
   el punto 2). Nginx cortó un `POST` a los 5 s (`proxy_read_timeout`) y devolvió 503, pero
   `export-svc` lo procesó igual **32 s después**: el cliente creyó que falló y el trabajo existía.
   Es exactamente el caso que resuelve R1. Desde entonces el script manda cada `POST` con su
   `Idempotency-Key` y reintenta ante 503 o timeout sin riesgo de duplicar.
2. **El watchdog del TP II pelea con los cambios intencionales.** Reinicia todo contenedor en
   estado `exited` sin distinguir una caída de un `docker compose stop`: a 1 minuto de detener la
   observabilidad para medir, la volvió a levantar (carga 12). También intentó reiniciar un worker
   que compose estaba eliminando al bajar de 3 a 1 réplica ("container is marked for removal").
   Por eso en la medición final se usó `docker pause`, que el watchdog no toca. El arreglo de fondo
   sería que el watchdog ignore los contenedores detenidos a propósito (por ejemplo, con una
   etiqueta) o reemplazarlo por un orquestador con política de reinicio real.
