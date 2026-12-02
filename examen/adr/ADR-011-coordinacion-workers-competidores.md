# ADR-011 — Coordinación entre workers competidores de export-svc

**Estado:** aceptado · **Fecha:** 01/12/2026 · **Variante:** D · **Autor:** Ivan Sanchez

## Contexto

En el TP II `export-svc` corría con un solo worker, que sacaba trabajos de una lista de Redis con
`BRPOPLPUSH`. Al probar el escalado (F7-C2) ya lo habíamos levantado con 3 réplicas, pero el
diseño tenía un problema que recién se ve con varios workers: el heartbeat de cada trabajo se
escribía **una sola vez** al tomarlo, con TTL de 15 s, y nunca se renovaba. Si un trabajo tardaba
más de 15 s, cualquier otro worker lo veía "huérfano", lo volvía a encolar y terminaba
ejecutándose dos veces. Tampoco había forma de cancelar un trabajo ni de pedir una exportación de
forma idempotente.

La variante D pide tres workers compitiendo sin duplicar trabajos (R2), retomar el trabajo de un
worker muerto en 30 s como máximo (R3), cancelación en 2 s sin archivo (R4) e `Idempotency-Key`
(R1). Hay que decidir dónde vive el estado compartido y cómo se evita que dos workers tomen el
mismo trabajo.

## Decisión

El estado compartido vive **todo en el mismo Redis** que ya usaba `export-svc`, y cada transición
se hace con **un script Lua**, que Redis ejecuta de forma atómica:

- **Cola:** un Redis Stream (`exports:jobs`) con un consumer group (`export-workers`).
  `XREADGROUP` le entrega cada mensaje a un solo consumidor, así que la toma ya es atómica. Cada
  worker procesa un trabajo por vez (loop secuencial con `count=1`).
- **Estado del trabajo:** `job:<id>` (JSON con status, attempts, worker_id, history, tiempos).
  Ese registro y el ACK del stream se actualizan en el mismo script.
- **Lease con fencing:** al empezar (`BEGIN_JOB`) se genera un `lease_token` por intento. Un hilo
  del worker renueva el lease cada 0,5 s (`RENEW_JOB`, que hace `XCLAIM` para resetear el idle).
  `FINISH_JOB` solo escribe si el mensaje sigue siendo de ese consumidor **y** el token coincide:
  un worker al que le reclamaron el trabajo no puede marcarlo `done` aunque "despierte" después.
- **Retoma (R3):** si un worker muere, deja de renovar. Pasados `EXPORT_CLAIM_IDLE_MS` = 15 s,
  otro worker lo toma con `XAUTOCLAIM`. Con un máximo de 3 intentos pasa a `failed`, así nada
  queda en `running` para siempre.
- **Cancelación (R4):** la API hace `CANCEL_JOB`. En `queued`/`retry` lo marca `cancelled` y
  cuando un worker lo recibe solo hace ACK. En `running` marca `cancel_requested`; el hilo de
  lease lo ve en la próxima renovación (≤ 0,5 s), lo cierra como `cancelled` y avisa al worker,
  que corta sin subir nada. Si la cancelación gana la carrera justo después de la subida,
  `FINISH_JOB` devuelve "cancelado" y el worker borra el objeto.
- **Idempotencia (R1):** `idem:<clave>` guarda `{job_id, sha256 del cuerpo canónico}` con
  `EX 86400`, y se crea en el mismo script que encola el trabajo. No puede quedar una clave sin
  trabajo, ni un trabajo duplicado por dos POST simultáneos con la misma clave.
- **Registro para auditar R2:** cada toma queda en `exports:takes` y cada finalización en
  `exports:completions` (más el `history` dentro del trabajo).

La base de Streams + fencing la había armado José Ascurra en el último commit del TP II (sin
probarla en la VM). Yo la validé, le agregué la idempotencia, la cancelación, el registro de tomas
y las métricas, y bajé el tiempo de reclamo de 60 s a 15 s para cumplir R3.

## Qué cambia respecto del almacenamiento del TP II

| | TP II | Ahora |
|---|---|---|
| Cola | Listas `export_queue` / `export_processing` | Stream + consumer group |
| Saber quién lo tiene | Clave de heartbeat con TTL fijo | Dueño del pending entry + `lease_token` |
| Renovación | Ninguna (bug de doble ejecución) | Cada 0,5 s |
| Estado | `job:<id>` escrito con `SET` sueltos | Mismo registro, pero solo desde scripts atómicos |
| Persistencia | Redis sin AOF | AOF `everysec` (agregado en el compose) |
| Nuevas claves | — | `idem:*`, `exports:takes`, `exports:completions`, `exports:durations` |

Las listas viejas no se migran: si quedan trabajos en ellas, la API y los workers se niegan a
arrancar (`LEGACY_PREFLIGHT`), para no mezclar los dos formatos.

## Alternativas descartadas

1. **NATS JetStream como cola de trabajo.** Ya lo tenemos como broker de eventos y tiene ACK,
   `max_deliver` y `AckWait`, que cubren R2 y R3. Lo descartamos porque R1 y R4 necesitan leer y
   cambiar el **estado** del trabajo (status, cancelación, clave de idempotencia) junto con la
   cola, y en NATS el estado tendría que ir a otro almacén (KV o Redis). Eso son dos escrituras sin
   transacción común, justo donde aparecen las carreras de "cancelé pero igual terminó".
2. **PostgreSQL con `SELECT ... FOR UPDATE SKIP LOCKED`.** Es el patrón clásico y transaccional,
   pero `export-svc` no tiene base relacional y agregar una por servicio sumaba otro contenedor a
   la VM de 1 vCPU, que ya está al límite (F7-C2).
3. **Quedarnos con las listas del TP II arreglando el heartbeat.** Era lo más chico, pero no hay
   forma atómica de saber qué worker tiene qué trabajo ni de impedir que un worker reclamado
   escriba `done` tarde (no hay fencing). Habría que reinventar lo que el consumer group ya da.

## Consecuencias

**Positivas**
- Toma atómica, retoma automática y fencing sin coordinador extra; escala con `--scale`.
- Cancelación e idempotencia sin carreras, porque todo pasa por scripts atómicos sobre el mismo dato.

**Negativas (las aceptamos sabiendo esto)**
- **Entrega al menos una vez, no exactamente una vez.** Si un worker muere a mitad, el trabajo se
  *empieza* dos veces (se ve en el `history`); lo que garantizamos es que se **completa** una sola
  vez y que el trabajo apunta solo al archivo del intento ganador. El costo es repetir la llamada
  a Gitea. Si el worker murió justo **después** de subir su CSV, ese archivo (con el
  `lease_token` del intento muerto en el nombre) queda huérfano en MinIO: no lo limpiamos, sería
  una tarea de mantenimiento aparte.
- **Más complejidad:** la lógica crítica está en Lua dentro de strings de Python, que es más difícil
  de leer y de depurar. Lo compensamos con tests contra un Redis real (`make examen-test`).
- **Redis pasa a ser crítico** (cola + estado + idempotencia) y es una sola instancia. Si se cae,
  `POST`/`DELETE` devuelven 503 y los workers esperan. Con AOF `everysec` se puede perder hasta
  ~1 s de cambios en un corte abrupto. Solo funciona con Redis standalone (los scripts tocan
  claves que no declaran, algo que Redis Cluster no permite).
- **Una cancelación no interrumpe una llamada HTTP en curso.** Si el worker está esperando a Gitea
  (hasta 10 s de timeout), el estado pasa a `cancelled` en ≤ 0,5 s igual, porque lo hace el hilo
  de lease, pero el hilo principal recién se entera cuando vuelve la respuesta, y en ese momento
  descarta el resultado sin subir nada.
- **El reclamo tiene un piso de 15 s.** Bajarlo acelera R3 pero arriesga reclamar trabajos de
  workers vivos que tuvieron una pausa larga (GC, VM saturada). El fencing evita el doble `done`,
  pero no la doble ejecución.
- **Métricas centralizadas en la API:** los workers no exponen HTTP; dejan cada duración en
  `exports:durations` y la API la vuelca al histograma `export_job_duration_seconds` en cada
  scrape. Esto funciona con **una** réplica de la API: con dos, cada una vería solo parte.
