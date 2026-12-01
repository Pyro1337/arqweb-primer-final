"""Redis Streams protocol (Redis >= 6.2, standalone Redis, decoded responses)."""
import os

STREAM = "exports:jobs"
GROUP = "export-workers"
LEGACY_QUEUE = "export_queue"
LEGACY_PROCESSING = "export_processing"
IO_TIMEOUT = float(os.getenv("EXPORT_IO_TIMEOUT_SECONDS", "10"))
# R3: un trabajo de un worker muerto se reclama tras 15 s sin renovacion (limite pedido: 30 s)
CLAIM_IDLE_MS = int(os.getenv("EXPORT_CLAIM_IDLE_MS", "15000"))
POLL_MS = int(os.getenv("EXPORT_POLL_MS", "1000"))
MAX_ATTEMPTS = int(os.getenv("EXPORT_MAX_ATTEMPTS", "3"))
# el hilo del lease consulta la cancelacion con esta frecuencia (R4 pide <= 2 s)
CANCEL_POLL_S = float(os.getenv("EXPORT_CANCEL_POLL_SECONDS", "0.5"))
IDEMPOTENCY_TTL = 24 * 3600
# registros para verificar R2 (quien tomo cada trabajo, quien lo termino) y R5 (duraciones)
TAKES = "exports:takes"
COMPLETIONS = "exports:completions"
DURATIONS = "exports:durations"

# Fail closed, never migrate/delete legacy data. Standalone Redis only.
_LEGACY_CHECK = """
for _, key in ipairs({KEYS[#KEYS-1], KEYS[#KEYS]}) do
  local kind = redis.call('TYPE', key).ok
  if kind ~= 'none' and kind ~= 'list' then
    return redis.error_reply('invalid legacy export queue type')
  end
  if kind == 'list' and redis.call('LLEN', key) > 0 then
    return redis.error_reply('legacy export backlog: drain before upgrade')
  end
end
"""
LEGACY_PREFLIGHT = _LEGACY_CHECK + "return 1"

_NOW = """
local _t = redis.call('TIME')
local now = tonumber(_t[1]) + tonumber(_t[2]) / 1000000
"""

# Check all predictable errors BEFORE writing: Lua does not roll back runtime errors.
# KEYS: job, stream, legacy queue, legacy processing.
CREATE_JOB = _LEGACY_CHECK + """
local kind = redis.call('TYPE', KEYS[2]).ok
if kind ~= 'none' and kind ~= 'stream' then
  return redis.error_reply('invalid queue type')
end
if redis.call('EXISTS', KEYS[1]) == 1 then
  return redis.error_reply('job exists')
end
local id = redis.call('XADD', KEYS[2], '*', 'job_id', ARGV[1])
redis.call('SET', KEYS[1], ARGV[2])
return id
"""

# Igual que CREATE_JOB pero con Idempotency-Key, todo en un solo script atomico.
# KEYS: idem key, stream, legacy queue, legacy processing.
# ARGV: job_id nuevo, job json, hash del cuerpo, ttl.
# Devuelve {'created', job_id} | {'replay', job_id} | {'conflict', job_id}
CREATE_JOB_IDEM = _LEGACY_CHECK + """
local kind = redis.call('TYPE', KEYS[2]).ok
if kind ~= 'none' and kind ~= 'stream' then
  return redis.error_reply('invalid queue type')
end
local prev = redis.call('GET', KEYS[1])
if prev then
  local ok, rec = pcall(cjson.decode, prev)
  if ok and type(rec) == 'table' and type(rec.job_id) == 'string' then
    if rec.body_hash == ARGV[3] then return {'replay', rec.job_id} end
    return {'conflict', rec.job_id}
  end
  return redis.error_reply('invalid idempotency record')
end
local job_key = 'job:' .. ARGV[1]
if redis.call('EXISTS', job_key) == 1 then
  return redis.error_reply('job exists')
end
redis.call('XADD', KEYS[2], '*', 'job_id', ARGV[1])
redis.call('SET', job_key, ARGV[2])
redis.call('SET', KEYS[1], cjson.encode({job_id = ARGV[1], body_hash = ARGV[3]}),
           'EX', tonumber(ARGV[4]))
return {'created', ARGV[1]}
"""

# Cancelacion pedida por la API. KEYS: job. Devuelve {resultado, job json o estado}.
# queued/retry -> cancelled al instante (el worker hace XACK al verlo);
# running -> cancel_requested, el worker lo marca cancelled; done/failed -> conflicto.
CANCEL_JOB = _NOW + """
local raw = redis.call('GET', KEYS[1])
if not raw then return {'missing', ''} end
local ok, job = pcall(cjson.decode, raw)
if not ok or type(job) ~= 'table' then return {'missing', ''} end
local s = job.status
if s == 'cancelled' then return {'cancelled', raw} end
if s == 'queued' or s == 'retry' then
  job.status = 'cancelled'
  job.cancelled_at = now
  job.finished_at = now
  raw = cjson.encode(job)
  redis.call('SET', KEYS[1], raw)
  return {'cancelled', raw}
end
if s == 'running' then
  job.cancel_requested = true
  job.cancel_requested_at = now
  raw = cjson.encode(job)
  redis.call('SET', KEYS[1], raw)
  return {'cancelling', raw}
end
return {'conflict', raw}
"""

# La API vacia las duraciones que dejaron los workers y las vuelca al histograma.
DRAIN_DURATIONS = """
local items = redis.call('LRANGE', KEYS[1], 0, -1)
redis.call('DEL', KEYS[1])
return items
"""

# Cierre terminal comun a los scripts del worker (KEYS[2]=stream, ARGV[1]=group,
# ARGV[2]=message id, ARGV[3]=consumer). Registra la duracion una sola vez.
_TERMINAL = """
local function terminal(job, status)
  job.status = status
  job.finished_at = now
  if status == 'cancelled' then job.cancelled_at = now end
  if job.started_at then
    redis.call('RPUSH', '""" + DURATIONS + """', status .. ' ' .. (now - job.started_at))
    redis.call('LTRIM', '""" + DURATIONS + """', -10000, -1)
  end
  if status == 'done' then
    redis.call('RPUSH', '""" + COMPLETIONS + """', job.job_id .. ' ' .. ARGV[3])
  end
  redis.call('SET', KEYS[1], cjson.encode(job))
  redis.call('XACK', KEYS[2], ARGV[1], ARGV[2])
end
"""


import json
import re
import uuid
from redis.exceptions import ResponseError

# The pending-entry owner AND per-attempt fencing token are checked inside the
# same Redis script as every state write/ACK. A reclaimed owner cannot commit.
BEGIN_JOB = _NOW + _TERMINAL + """
local pending = redis.call('XPENDING', KEYS[2], ARGV[1], ARGV[2], ARGV[2], 1)
if #pending == 0 or pending[1][2] ~= ARGV[3] then return nil end
local raw = redis.call('GET', KEYS[1])
local ok, job = pcall(cjson.decode, raw or '')
local function fail(code)
  redis.call('SET', KEYS[1], cjson.encode({job_id=ARGV[5],status='failed',error=code}))
  redis.call('XACK', KEYS[2], ARGV[1], ARGV[2])
  return nil
end
if not ok or type(job) ~= 'table' or job.job_id ~= ARGV[5] or
   type(job.repo) ~= 'string' or type(job.format) ~= 'string' or
   type(job.attempts or 0) ~= 'number' or (job.attempts or 0) < 0 or
   (job.attempts or 0) % 1 ~= 0 then
  return fail('invalid_job_metadata')
end
if job.status == 'done' or job.status == 'failed' or job.status == 'cancelled' then
  redis.call('XACK', KEYS[2], ARGV[1], ARGV[2])
  return nil
end
if job.cancel_requested then
  terminal(job, 'cancelled')
  return nil
end
if (job.attempts or 0) >= tonumber(ARGV[6]) then
  job.status = 'failed'
  job.error = 'attempts_exhausted'
  redis.call('SET', KEYS[1], cjson.encode(job))
  redis.call('XACK', KEYS[2], ARGV[1], ARGV[2])
  return nil
end
job.attempts = (job.attempts or 0) + 1
job.status = 'running'
job.lease_token = ARGV[4]
job.consumer = ARGV[3]
job.worker = ARGV[3]
job.worker_id = ARGV[3]
job.started_at = now
if type(job.history) ~= 'table' then job.history = {} end
table.insert(job.history, {worker_id = ARGV[3], attempt = job.attempts, at = now})
redis.call('RPUSH', '""" + TAKES + """', ARGV[5] .. ' ' .. ARGV[3] .. ' ' .. job.attempts)
raw = cjson.encode(job)
redis.call('SET', KEYS[1], raw)
return raw
"""

# Devuelve 0 (lease perdido), 1 (aplicado) o 2 (el trabajo quedo cancelled).
FINISH_JOB = _NOW + _TERMINAL + """
local pending = redis.call('XPENDING', KEYS[2], ARGV[1], ARGV[2], ARGV[2], 1)
if #pending == 0 or pending[1][2] ~= ARGV[3] then return 0 end
local raw = redis.call('GET', KEYS[1])
if not raw then return 0 end
local job = cjson.decode(raw)
if job.lease_token ~= ARGV[4] or job.status ~= 'running' then return 0 end
if job.cancel_requested then
  terminal(job, 'cancelled')
  return 2
end
local extra = cjson.decode(ARGV[6])
local status = ARGV[5]
if status == 'retry' and job.attempts >= tonumber(ARGV[7]) then status = 'failed' end
for k,v in pairs(extra) do job[k] = v end
if status == 'done' or status == 'failed' then
  terminal(job, status)
else
  job.status = status
  redis.call('SET', KEYS[1], cjson.encode(job))
end
return 1
"""

# Renueva el lease; si la API pidio cancelar, lo cierra como cancelled y devuelve 2.
RENEW_JOB = _NOW + _TERMINAL + """
local pending = redis.call('XPENDING', KEYS[2], ARGV[1], ARGV[2], ARGV[2], 1)
if #pending == 0 or pending[1][2] ~= ARGV[3] then return 0 end
local raw = redis.call('GET', KEYS[1])
if not raw then return 0 end
local ok, job = pcall(cjson.decode, raw)
if not ok or type(job) ~= 'table' or job.lease_token ~= ARGV[4] or job.status ~= 'running' then return 0 end
if job.cancel_requested then
  terminal(job, 'cancelled')
  return 2
end
redis.call('XCLAIM', KEYS[2], ARGV[1], ARGV[3], 0, ARGV[2], 'JUSTID')
return 1
"""


class StreamQueue:
    def __init__(self, connection, consumer=None, claim_idle_ms=CLAIM_IDLE_MS, poll_ms=POLL_MS,
                 max_attempts=MAX_ATTEMPTS):
        if not (1 <= poll_ms <= 10000 and 1 <= claim_idle_ms <= 3600000 and
                1 <= max_attempts <= 100 and 0 < IO_TIMEOUT <= 60):
            raise ValueError('invalid export queue configuration')
        self.r = connection
        self.consumer = consumer or uuid.uuid4().hex
        self.claim_idle_ms = claim_idle_ms
        self.poll_ms = poll_ms
        self.max_attempts = max_attempts
        self.claim_cursor = '0-0'
        self.preflight()
        try:
            self.r.xgroup_create(STREAM, GROUP, id='0-0', mkstream=True)
        except ResponseError as exc:
            if not str(exc).startswith('BUSYGROUP'):
                raise

    def preflight(self):
        self.r.eval(LEGACY_PREFLIGHT, 2, LEGACY_QUEUE, LEGACY_PROCESSING)

    def next_delivery(self):
        self.preflight()
        result = self.r.xautoclaim(STREAM, GROUP, self.consumer, self.claim_idle_ms,
                                  start_id=self.claim_cursor, count=1)
        self.claim_cursor = result[0]
        if result[1]:
            return result[1][0]
        result = self.r.xreadgroup(GROUP, self.consumer, {STREAM: '>'}, count=1, block=self.poll_ms)
        return result[0][1][0] if result else None

    def begin(self, message_id, fields):
        job_id = fields.get('job_id', '') if isinstance(fields, dict) else ''
        if not isinstance(job_id, str) or not re.fullmatch(r'job-[a-f0-9]{8,32}', job_id):
            job_id = 'invalid-' + message_id
        raw = self.r.eval(BEGIN_JOB, 2, 'job:' + job_id, STREAM,
                          GROUP, message_id, self.consumer, uuid.uuid4().hex, job_id, self.max_attempts)
        return json.loads(raw) if raw else None

    def finish(self, message_id, job, status, **extra):
        return int(self.r.eval(FINISH_JOB, 2, 'job:' + job['job_id'], STREAM,
                              GROUP, message_id, self.consumer, job['lease_token'], status,
                              json.dumps(extra), self.max_attempts))

    def renew(self, message_id, job):
        return int(self.r.eval(RENEW_JOB, 2, 'job:' + job['job_id'], STREAM,
                              GROUP, message_id, self.consumer, job['lease_token']))
