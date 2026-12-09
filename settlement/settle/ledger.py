"""Settlement notification ledger (Redis-backed, atomic).

One ledger exists per *source* (per independent RQ/Redis deployment). Every key
and every notification id is scoped by source, so the same job id in two Redis
deployments produces two independent settlements.

Guarantees
----------
* **One notification per terminal job.** The notification id is a deterministic
  function of ``(source, job_id, terminal_status)`` and creation is an atomic
  Lua ``SET-if-not-exists``; retried terminal events and the reconciliation
  scan can never create a second record.
* **Stable attribution.** The receiver generation is captured at creation time
  and never changes. Re-delivery always targets that same generation, even after
  a later cutover.
* **Leased, retriable delivery.** A pump claims due notifications under an
  expiring lease. Unacknowledged claims become claimable again when the lease
  expires, so a crashed pump never strands a notification. There is no permanent
  dead-letter: unconfirmed notifications are retried with capped backoff until
  the receiver confirms, which is what lets a receiver that recorded a
  notification but whose reply was lost confirm it later — exactly once.
"""

from __future__ import annotations

import enum
import time
from dataclasses import dataclass, field
from typing import Any

from .ids import normalize_source, notification_id


class NotificationState(str, enum.Enum):
    PENDING = 'pending'        # waiting for (next) delivery attempt
    IN_FLIGHT = 'in_flight'    # leased to a pump, awaiting confirmation
    CONFIRMED = 'confirmed'    # receiver durably acknowledged


class LedgerError(RuntimeError):
    pass


# --------------------------------------------------------------------------- #
# Lua scripts. No cjson.parse is used (opaque JSON is carried as a string) so
# the same scripts run on real Redis and the lupa-backed fakeredis used in tests.
# --------------------------------------------------------------------------- #

# KEYS[1] = notification hash
# KEYS[2] = by-job index hash
# KEYS[3] = due zset
# KEYS[4] = state:pending set
# KEYS[5] = state:in_flight set
# KEYS[6] = state:confirmed set
# KEYS[7] = receiver index set
# KEYS[8] = all-notifications set
# ARGV    = ntf_id, job_id, generation, receiver_id, receiver_url, status,
#           payload_json, terminal_at(iso), now(epoch float)
_CREATE = """
if redis.call('exists', KEYS[1]) == 1 then
  return {0, redis.call('hget', KEYS[1], 'state')}
end
redis.call('hset', KEYS[1],
  'ntf_id', ARGV[1],
  'job_id', ARGV[2],
  'generation', ARGV[3],
  'receiver_id', ARGV[4],
  'receiver_url', ARGV[5],
  'status', ARGV[6],
  'payload', ARGV[7],
  'terminal_at', ARGV[8],
  'state', 'pending',
  'attempts', '0',
  'created_at', ARGV[9],
  'updated_at', ARGV[9],
  'lease_owner', '',
  'lease_until', '0',
  'last_attempt_at', '',
  'last_error', '',
  'last_http_status', '')
redis.call('hset', KEYS[2], ARGV[2], ARGV[1])
redis.call('zadd', KEYS[3], ARGV[9], ARGV[1])
redis.call('sadd', KEYS[4], ARGV[1])
redis.call('sadd', KEYS[7], ARGV[1])
redis.call('sadd', KEYS[8], ARGV[1])
return {1, 'pending'}
"""

# Claim a batch of candidate ntf ids. Candidates are read by the caller with
# ZRANGEBYSCORE and passed in as keys; the script atomically skips anything a
# competing pump already holds under a live lease.
# KEYS[1] = due zset
# KEYS[2] = state:pending set
# KEYS[3] = state:in_flight set
# then one notification hash key per candidate
# ARGV[1] = owner, ARGV[2] = now, ARGV[3] = lease_until
_CLAIM = """
local claimed = {}
local now = tonumber(ARGV[2])
for i = 4, #KEYS do
  local k = KEYS[i]
  if redis.call('exists', k) == 1 then
    local state = redis.call('hget', k, 'state')
    local lease_until = tonumber(redis.call('hget', k, 'lease_until') or '0')
    local claimable = false
    if state == 'pending' then
      claimable = true
    elseif state == 'in_flight' and lease_until <= now then
      claimable = true
    end
    if claimable then
      local id = redis.call('hget', k, 'ntf_id')
      redis.call('hset', k, 'state', 'in_flight',
                      'lease_owner', ARGV[1],
                      'lease_until', ARGV[3],
                      'updated_at', ARGV[2])
      redis.call('zadd', KEYS[1], ARGV[3], id)
      if state == 'pending' then
        redis.call('srem', KEYS[2], id)
      end
      redis.call('sadd', KEYS[3], id)
      claimed[#claimed + 1] = id
    end
  end
end
return claimed
"""

# KEYS[1] = notif hash, KEYS[2] = due zset,
# KEYS[3] = in_flight set, KEYS[4] = confirmed set
# ARGV[1] = ntf_id, ARGV[2] = now, ARGV[3] = http_status
_CONFIRM = """
if redis.call('exists', KEYS[1]) == 0 then
  return {0, 'missing'}
end
local state = redis.call('hget', KEYS[1], 'state')
if state == 'confirmed' then
  return {0, 'confirmed'}
end
redis.call('hset', KEYS[1], 'state', 'confirmed',
                  'confirmed_at', ARGV[2],
                  'updated_at', ARGV[2],
                  'last_http_status', ARGV[3],
                  'lease_owner', '',
                  'lease_until', '0')
redis.call('zrem', KEYS[2], ARGV[1])
redis.call('srem', KEYS[3], ARGV[1])
redis.call('sadd', KEYS[4], ARGV[1])
return {1, 'confirmed'}
"""

# KEYS[1] = notif hash, KEYS[2] = due zset,
# KEYS[3] = in_flight set, KEYS[4] = pending set
# ARGV[1] = ntf_id, ARGV[2] = now, ARGV[3] = next_due,
# ARGV[4] = error, ARGV[5] = http_status
_FAIL = """
if redis.call('exists', KEYS[1]) == 0 then
  return 'missing'
end
local state = redis.call('hget', KEYS[1], 'state')
if state == 'confirmed' then
  return 'confirmed'
end
local attempts = tonumber(redis.call('hget', KEYS[1], 'attempts') or '0') + 1
redis.call('hset', KEYS[1], 'state', 'pending',
                  'attempts', tostring(attempts),
                  'next_due_at', ARGV[3],
                  'last_attempt_at', ARGV[2],
                  'last_error', ARGV[4],
                  'last_http_status', ARGV[5],
                  'updated_at', ARGV[2],
                  'lease_owner', '',
                  'lease_until', '0')
redis.call('zadd', KEYS[2], ARGV[3], ARGV[1])
redis.call('srem', KEYS[3], ARGV[1])
redis.call('sadd', KEYS[4], ARGV[1])
return 'pending'
"""


@dataclass
class NotificationRecord:
    ntf_id: str
    source: str
    job_id: str
    status: str                       # 'finished' | 'failed'
    generation: int
    receiver_id: str
    receiver_url: str
    state: NotificationState
    attempts: int
    created_at: float
    updated_at: float
    terminal_at: str
    payload: dict[str, Any] = field(default_factory=dict)
    confirmed_at: float | None = None
    last_attempt_at: float | None = None
    last_error: str = ''
    last_http_status: str = ''
    lease_owner: str = ''
    lease_until: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        out = dict(self.__dict__)
        out['state'] = self.state.value
        return out

    @property
    def is_confirmed(self) -> bool:
        return self.state is NotificationState.CONFIRMED


class Ledger:
    def __init__(self, connection, source: str, key_prefix: str = 'settle'):
        self.connection = connection
        self.source = normalize_source(source)
        p = f'{key_prefix}:{self.source}'
        self.prefix = p
        self.byjob_key = f'{p}:byjob'
        self.due_key = f'{p}:due'
        self.state_keys = {s: f'{p}:state:{s.value}' for s in NotificationState}
        self.all_key = f'{p}:all'
        self._recv_set_cache: dict[str, str] = {}

        self._create = self.connection.register_script(_CREATE)
        self._claim = self.connection.register_script(_CLAIM)
        self._confirm = self.connection.register_script(_CONFIRM)
        self._fail = self.connection.register_script(_FAIL)

    # ------------------------------------------------------------- key helpers
    def notif_key(self, ntf_id: str) -> str:
        return f'{self.prefix}:notif:{ntf_id}'

    def recv_set_key(self, receiver_id: str) -> str:
        return f'{self.prefix}:recv:{receiver_id}'

    def make_id(self, job_id: str, terminal_status: str) -> str:
        return notification_id(self.source, job_id, terminal_status)

    # ------------------------------------------------------------- create
    def record_terminal(
        self,
        *,
        job_id: str,
        terminal_status: str,
        generation: int,
        receiver_id: str,
        receiver_url: str,
        payload: dict[str, Any],
        terminal_at: str,
        now: float | None = None,
    ) -> tuple[NotificationRecord, bool]:
        """Idempotently create the notification for a terminal job.

        Returns ``(record, created)``; ``created=False`` when the notification
        already existed (the stored record, with its immutable attribution, is
        returned).
        """
        ntf_id = self.make_id(job_id, terminal_status)
        now = time.time() if now is None else now
        import json

        payload_json = json.dumps(payload, separators=(',', ':'), default=str)
        created_flag, _state = self._create(
            keys=[
                self.notif_key(ntf_id),
                self.byjob_key,
                self.due_key,
                self.state_keys[NotificationState.PENDING],
                self.state_keys[NotificationState.IN_FLIGHT],
                self.state_keys[NotificationState.CONFIRMED],
                self.recv_set_key(receiver_id),
                self.all_key,
            ],
            args=[
                ntf_id, job_id, int(generation), receiver_id, receiver_url,
                terminal_status, payload_json, terminal_at, repr(float(now)),
            ],
        )
        return self.get(ntf_id), bool(int(created_flag))

    # ------------------------------------------------------------- claiming
    def claim_due(self, owner: str, *, batch_size: int = 16, lease_seconds: float = 30.0,
                  now: float | None = None) -> list[NotificationRecord]:
        now = time.time() if now is None else now
        candidates = self.connection.zrangebyscore(self.due_key, 0, now, start=0, num=batch_size)
        if not candidates:
            return []
        keys = [self.due_key, self.state_keys[NotificationState.PENDING],
                self.state_keys[NotificationState.IN_FLIGHT]]
        keys += [self.notif_key(cid.decode() if isinstance(cid, bytes) else cid) for cid in candidates]
        lease_until = now + lease_seconds
        claimed = self._claim(keys=keys, args=[owner, repr(float(now)), repr(float(lease_until))])
        return [self.get(cid.decode() if isinstance(cid, bytes) else cid) for cid in claimed]

    # ------------------------------------------------------------- outcomes
    def confirm(self, ntf_id: str, *, http_status: int = 200, now: float | None = None) -> tuple[bool, str]:
        now = time.time() if now is None else now
        changed, state = self._confirm(
            keys=[
                self.notif_key(ntf_id), self.due_key,
                self.state_keys[NotificationState.IN_FLIGHT],
                self.state_keys[NotificationState.CONFIRMED],
            ],
            args=[ntf_id, repr(float(now)), str(http_status)],
        )
        return bool(int(changed)), (state.decode() if isinstance(state, bytes) else state)

    def fail_delivery(self, ntf_id: str, *, error: str, http_status: str,
                      next_due: float, now: float | None = None) -> str:
        now = time.time() if now is None else now
        state = self._fail(
            keys=[
                self.notif_key(ntf_id), self.due_key,
                self.state_keys[NotificationState.IN_FLIGHT],
                self.state_keys[NotificationState.PENDING],
            ],
            args=[ntf_id, repr(float(now)), repr(float(next_due)), error[:500], str(http_status)],
        )
        return state.decode() if isinstance(state, bytes) else state

    # ------------------------------------------------------------- queries
    def get(self, ntf_id: str) -> NotificationRecord:
        raw = self.connection.hgetall(self.notif_key(ntf_id))
        if not raw:
            raise LedgerError(f'unknown notification {ntf_id!r}')
        return self._hydrate(ntf_id, raw)

    def find_by_job(self, job_id: str) -> NotificationRecord | None:
        ntf_id = self.connection.hget(self.byjob_key, job_id)
        if ntf_id is None:
            return None
        return self.get(ntf_id.decode() if isinstance(ntf_id, bytes) else ntf_id)

    def list_notifications(
        self,
        *,
        state: NotificationState | None = None,
        receiver_id: str | None = None,
        job_id: str | None = None,
    ) -> list[NotificationRecord]:
        if job_id is not None:
            found = self.find_by_job(job_id)
            if found is None:
                return []
            if state is not None and found.state is not state:
                return []
            if receiver_id is not None and found.receiver_id != receiver_id:
                return []
            return [found]

        if receiver_id is not None:
            ids = self.connection.smembers(self.recv_set_key(receiver_id))
        elif state is not None:
            ids = self.connection.smembers(self.state_keys[state])
        else:
            ids = self.connection.smembers(self.all_key)

        records = []
        for raw_id in ids:
            ntf_id = raw_id.decode() if isinstance(raw_id, bytes) else raw_id
            data = self.connection.hgetall(self.notif_key(ntf_id))
            if data:
                records.append(self._hydrate(ntf_id, data))
        if state is not None:
            records = [r for r in records if r.state is state]
        if receiver_id is not None:
            records = [r for r in records if r.receiver_id == receiver_id]
        records.sort(key=lambda r: r.created_at)
        return records

    def stats(self) -> dict[str, int]:
        out = {s.value: self.connection.scard(self.state_keys[s]) for s in NotificationState}
        out['total'] = self.connection.scard(self.all_key)
        out['due'] = self.connection.zcount(self.due_key, 0, time.time())
        return out

    def _hydrate(self, ntf_id: str, raw: dict[Any, Any]) -> NotificationRecord:
        import json

        d = {(k.decode() if isinstance(k, bytes) else k): (v.decode() if isinstance(v, bytes) else v)
             for k, v in raw.items()}

        def fnum(key: str) -> float:
            val = d.get(key, '')
            return float(val) if val not in ('', None) else 0.0

        payload: dict[str, Any] = {}
        if d.get('payload'):
            try:
                payload = json.loads(d['payload'])
            except (ValueError, TypeError):
                payload = {}
        return NotificationRecord(
            ntf_id=d.get('ntf_id', ntf_id),
            source=self.source,
            job_id=d['job_id'],
            status=d['status'],
            generation=int(d['generation']),
            receiver_id=d['receiver_id'],
            receiver_url=d['receiver_url'],
            state=NotificationState(d['state']),
            attempts=int(d.get('attempts', 0)),
            created_at=fnum('created_at'),
            updated_at=fnum('updated_at'),
            terminal_at=d.get('terminal_at', ''),
            payload=payload,
            confirmed_at=(float(d['confirmed_at']) if d.get('confirmed_at') else None),
            last_attempt_at=(float(d['last_attempt_at']) if d.get('last_attempt_at') else None),
            last_error=d.get('last_error', ''),
            last_http_status=d.get('last_http_status', ''),
            lease_owner=d.get('lease_owner', ''),
            lease_until=fnum('lease_until'),
        )
