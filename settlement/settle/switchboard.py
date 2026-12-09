"""Online receiver cutover.

A :class:`Switchboard` holds the ordered list of receiver *generations* for one
source. Each generation binds a receiver id to a base URL. The *current*
generation is where freshly terminal jobs are settled; older generations stay
addressable so in-flight, already-attributed notifications keep being retried
against their original receiver.

Cutover rule implemented here (see module docs of :mod:`settle`):

* a job whose terminal state is committed **before** a switch is requested is
  attributed to the old receiver;
* a job whose terminal state is committed **after** the switch is confirmed is
  attributed to the new receiver — even if the job was enqueued while the old
  address was active;
* a terminal state overlapping the switch itself may land on either side, but
  once attributed (the ledger record is created) the attribution is immutable.

Switching is an atomic ``INCR`` on a generation counter plus a config write, so
a confirmed switch has a single linearization point and repeated requests are
idempotent.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from urllib.parse import urlparse

from .ids import normalize_source


class UnknownReceiverError(KeyError):
    """Raised when a receiver id / generation is not registered for a source."""


@dataclass(frozen=True)
class Receiver:
    receiver_id: str
    generation: int
    base_url: str
    created_at: float
    active: bool


def _validate_url(url: str) -> str:
    parsed = urlparse(url)
    if parsed.scheme not in ('http', 'https') or not parsed.netloc:
        raise ValueError(f'base_url must be an http(s) URL, got {url!r}')
    return url.rstrip('/')


class Switchboard:
    """Receiver generations for a single source, stored in that source's Redis.

    Redis layout (all keys prefixed by ``<key_prefix>``)::

        <prefix>:config   hash   current_generation -> int
        <prefix>:gens     hash   generation(int)    -> JSON(receiver descriptor)
    """

    def __init__(self, connection, source: str, key_prefix: str = 'settle'):
        self.connection = connection
        self.source = normalize_source(source)
        self.prefix = f'{key_prefix}:{self.source}'
        self.config_key = f'{self.prefix}:config'
        self.gens_key = f'{self.prefix}:gens'

    # ------------------------------------------------------------------ setup
    def initialize(self, receiver_id: str, base_url: str) -> Receiver:
        """Register the first receiver. No-op-ish if already initialized."""
        base_url = _validate_url(base_url)
        if self.connection.hlen(self.gens_key):
            raise RuntimeError(f'switchboard for source {self.source!r} is already initialized')
        now = time.time()
        receiver = Receiver(receiver_id, 0, base_url, now, active=True)
        pipe = self.connection.pipeline()
        pipe.hset(self.gens_key, 0, self._dump(receiver))
        pipe.hset(self.config_key, 'current_generation', 0)
        pipe.execute()
        return receiver

    # ---------------------------------------------------------------- switch
    def switch(self, receiver_id: str, base_url: str) -> Receiver:
        """Atomically promote a new receiver to the current generation.

        Returns the new :class:`Receiver`. The generation counter only ever
        moves forward; two concurrent switches get two distinct generations and
        both succeed (each is a legitimate confirmed switch).
        """
        self._require_initialized()
        base_url = _validate_url(base_url)
        new_generation = self.connection.hincrby(self.config_key, 'current_generation', 1)
        receiver = Receiver(receiver_id, new_generation, base_url, time.time(), active=True)
        self.connection.hset(self.gens_key, new_generation, self._dump(receiver))
        # previous generations remain in `gens`; mark them inactive for reporting
        return receiver

    def current(self) -> Receiver:
        self._require_initialized()
        gen = int(self.connection.hget(self.config_key, 'current_generation'))
        return self.get_generation(gen)

    def get_generation(self, generation: int) -> Receiver:
        raw = self.connection.hget(self.gens_key, int(generation))
        if raw is None:
            raise UnknownReceiverError(
                f'source {self.source!r} has no receiver generation {generation}'
            )
        return self._load(raw, generation)

    def history(self) -> list[Receiver]:
        """All generations, oldest first; ``active`` flags the current one."""
        self._require_initialized()
        current_gen = int(self.connection.hget(self.config_key, 'current_generation'))
        out: list[Receiver] = []
        for gen_raw, payload in self.connection.hgetall(self.gens_key).items():
            gen = int(gen_raw)
            receiver = self._load(payload, gen)
            if gen != current_gen:
                object.__setattr__(receiver, 'active', False)
            out.append(receiver)
        out.sort(key=lambda r: r.generation)
        return out

    def resolve(self, generation: int) -> Receiver:
        """Resolve a (possibly superseded) generation for retry delivery."""
        return self.get_generation(generation)

    @property
    def is_initialized(self) -> bool:
        return bool(self.connection.hlen(self.gens_key))

    def _require_initialized(self) -> None:
        if not self.is_initialized:
            raise RuntimeError(
                f'switchboard for source {self.source!r} is not initialized; call initialize() first'
            )

    @staticmethod
    def _dump(receiver: Receiver) -> str:
        import json

        return json.dumps(
            {
                'receiver_id': receiver.receiver_id,
                'generation': receiver.generation,
                'base_url': receiver.base_url,
                'created_at': receiver.created_at,
            }
        )

    def _load(self, raw: bytes | str, generation: int) -> Receiver:
        import json

        data = json.loads(raw)
        current_gen = int(self.connection.hget(self.config_key, 'current_generation'))
        return Receiver(
            receiver_id=data['receiver_id'],
            generation=data['generation'],
            base_url=data['base_url'],
            created_at=data['created_at'],
            active=(data['generation'] == current_gen),
        )
