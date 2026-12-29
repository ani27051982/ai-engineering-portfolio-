# Author: Animesh Kumar Dubey

"""Where the router state lives: one process (memory plus a JSON file) or Redis.

The router state is the candidate version, the mode, the canary percent, the comparison
window id and a copy of the production version. Every request reads it, so it must be
cheap to read, and an admin change on one replica must reach all of them.

* ``LocalRouterStore`` (default): the state is held in memory and written to
  ``ROUTER_STATE_FILE`` so a restart resumes the experiment. One process only.
* ``RedisRouterStore`` (``REDIS_URL`` set): the state is one JSON value under
  ``<prefix>router:<model>``. Each replica keeps a local copy for ``ROUTER_CACHE_TTL_S``
  and drops it as soon as a message arrives on ``<prefix>router-changed:<model>``, which
  every writer publishes after it writes. So a change normally reaches every replica
  within one pub/sub round trip, and within the TTL if a message is lost. Promote,
  rollback and router changes run under a Redis lock
  (``SET <prefix>lock:release:<model> <token> NX PX``, released by a compare-and-delete
  Lua script), so only one of them runs at a time across all replicas. They read the
  state with ``read_locked``, never from the cache.

Requests never wait long for a store: one read at a time refreshes the cache in the
background, and meanwhile everybody routes on the copy they have. If Redis is down,
requests keep routing on the last state this replica saw (or, with no state at all,
production only with no experiment), and admin writes fail with 503.
"""

from __future__ import annotations

import contextlib
import json
import logging
import threading
import time
import uuid
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any, Protocol

from .config import redis_tls_options
from .registry import ModelRegistry, RegistryError
from .routing import Mode, RouterState

logger = logging.getLogger(__name__)

READ_WAIT_S = 1.0  # how long the request that starts a read of the state waits for it
FIRST_READ_WAIT_S = 10.0  # the same while this replica has no state at all


def new_window_id() -> str:
    return uuid.uuid4().hex[:16]


class RouterStoreUnavailable(RuntimeError):
    """The shared store cannot be written right now (Redis down)."""


class ReleaseLockBusy(RuntimeError):
    """Another promote, rollback or router change holds the release lock."""


class RouterStore(Protocol):
    shared: bool

    def get(self) -> RouterState: ...

    def read_locked(self) -> RouterState:
        """The current state for an admin action, never a cached one."""

    def put(self, state: RouterState) -> None: ...

    def release_lock(self) -> contextlib.AbstractContextManager[None]: ...

    def renew_lock(self) -> None:
        """Give the holder the full lock time again; ReleaseLockBusy if it has expired."""

    def stats(self) -> dict[str, float]: ...

    def close(self) -> None: ...


def _state_to_json(state: RouterState, **extra: Any) -> str:
    return json.dumps({**state.to_dict(), "window_id": state.window_id, **extra},
                      sort_keys=True)


def _state_from_dict(data: dict[str, Any]) -> RouterState:
    return RouterState(
        production_version=data.get("production_version"),
        candidate_version=data.get("candidate_version"),
        mode=Mode(data.get("mode", "off")),
        canary_percent=float(data.get("canary_percent", 0.0)),
        window_id=data.get("window_id") or new_window_id(),
    )


def _with_production(state: RouterState, production: str) -> RouterState:
    if production != state.production_version:
        state.production_version = production
        if state.candidate_version == production:
            state.candidate_version, state.mode = None, Mode.OFF
    return state


class LocalRouterStore:
    """Single process store: memory plus the router state file (the original design)."""

    shared = False

    def __init__(self, path: Path, registry: ModelRegistry) -> None:
        self.path = path
        self._lock = threading.RLock()
        self._state = RouterState(production_version=registry.get_production(),
                                  window_id=new_window_id())
        self._restore(registry)

    def _restore(self, registry: ModelRegistry) -> None:
        if not self.path.exists():
            return
        try:
            saved = json.loads(self.path.read_text())
            candidate = saved.get("candidate_version")
            if candidate:
                registry.get_version(candidate)
            if candidate and candidate != self._state.production_version:
                self._state.candidate_version = candidate
                self._state.mode = Mode(saved.get("mode", "off"))
                self._state.canary_percent = float(saved.get("canary_percent", 0.0))
                self._state.window_id = saved.get("window_id") or self._state.window_id
        except (ValueError, RegistryError, OSError) as exc:
            logger.warning("ignoring router state file %s: %s", self.path, exc)

    def get(self) -> RouterState:
        with self._lock:
            return RouterState(**vars(self._state))

    def put(self, state: RouterState) -> None:
        with self._lock:
            self._state = RouterState(**vars(state))
            self.path.parent.mkdir(parents=True, exist_ok=True)
            payload = {
                "candidate_version": state.candidate_version,
                "mode": state.mode.value,
                "canary_percent": state.canary_percent,
                "window_id": state.window_id,
            }
            self.path.write_text(json.dumps(payload, indent=2, sort_keys=True))

    def read_locked(self) -> RouterState:
        return self.get()

    @contextlib.contextmanager
    def release_lock(self) -> Iterator[None]:
        # Not self._lock: requests must not wait for an admin call. One process: the service
        # already lets only one admin call run at a time.
        yield

    def renew_lock(self) -> None:
        pass

    def stats(self) -> dict[str, float]:
        return {}

    def close(self) -> None:
        pass


_RELEASE_SCRIPT = """
if redis.call('get', KEYS[1]) == ARGV[1] then
    return redis.call('del', KEYS[1])
end
return 0
"""

_RENEW_SCRIPT = """
if redis.call('get', KEYS[1]) == ARGV[1] then
    return redis.call('pexpire', KEYS[1], ARGV[2])
end
return 0
"""


class RedisRouterStore:
    shared = True

    def __init__(self, client: Any, registry: ModelRegistry, model_name: str, *,
                 prefix: str = "msg:", cache_ttl_s: float = 2.0, lock_ttl_s: float = 30.0,
                 replica_id: str = "", pubsub_client: Any = None,
                 on_change: Callable[[RouterState], None] | None = None,
                 listen: bool = True, retry_after_s: float = 5.0) -> None:
        self.client = client
        self.registry = registry
        self.key = f"{prefix}router:{model_name}"
        self.channel = f"{prefix}router-changed:{model_name}"
        self.lock_key = f"{prefix}lock:release:{model_name}"
        self.cache_ttl_s = cache_ttl_s
        self.lock_ttl_ms = int(lock_ttl_s * 1000)
        self.replica_id = replica_id
        self.instance = uuid.uuid4().hex  # marks this store's own messages
        self.retry_after_s = retry_after_s
        self.on_change = on_change
        self._release = client.register_script(_RELEASE_SCRIPT)
        self._renew = client.register_script(_RENEW_SCRIPT)
        self._token = ""  # of the release lock, while this process holds it
        self._lock = threading.Lock()
        self._cached: RouterState | None = None
        self._generation = 0
        self._fetched_at = 0.0
        self._dirty = True
        self._changes = 0  # invalidations and own writes: a read that began earlier is void
        self._reading: threading.Event | None = None  # set when the running read ends
        self._retry_at = 0.0
        self._registry_seen: tuple[str, int] | None = None  # production, router generation
        self._registry_retry_at = 0.0
        self.counts = {"reads": 0, "invalidations": 0, "errors": 0, "stale_reads": 0}
        self._stop = threading.Event()
        self._subscribed = threading.Event()
        self._pubsub_client = pubsub_client or client
        self._thread: threading.Thread | None = None
        if listen:
            self._thread = threading.Thread(target=self._listen, name="router-pubsub",
                                            daemon=True)
            self._thread.start()

    @classmethod
    def from_url(cls, url: str, registry: ModelRegistry, model_name: str,
                 ca_cert: str | None = None, **kwargs: Any) -> "RedisRouterStore":
        """``rediss://`` URLs use TLS with certificate verification; ``ca_cert``
        (REDIS_CA_CERT, PEM text or a file path) adds a CA such as Memorystore's."""
        import redis

        tls = redis_tls_options(url, ca_cert)
        client = redis.Redis.from_url(url, socket_timeout=0.5, socket_connect_timeout=0.5,
                                      decode_responses=True, **tls)
        pubsub_client = redis.Redis.from_url(url, socket_connect_timeout=0.5,
                                             health_check_interval=10, decode_responses=True,
                                             **tls)
        return cls(client, registry, model_name, pubsub_client=pubsub_client, **kwargs)

    # ---- reads ----------------------------------------------------------------
    def get(self, wait_s: float = 0.0) -> RouterState:
        """The state to route on. At most one read runs at a time, on a thread of its own: the
        caller who starts it waits READ_WAIT_S for it at most, the others (unless ``wait_s``)
        use the copy they have. So a store that hangs never holds up the requests."""
        now = time.monotonic()
        with self._lock:
            known = self._cached is not None
            if known and (now < self._retry_at or (
                    not self._dirty and now - self._fetched_at < self.cache_ttl_s)):
                return RouterState(**vars(self._cached))
            if self._reading is None:
                self._reading, wait_s = threading.Event(), max(wait_s, READ_WAIT_S)
                threading.Thread(target=self._refresh, args=(self._reading,),
                                 name="router-read", daemon=True).start()
            reading = self._reading
        reading.wait(wait_s if known else FIRST_READ_WAIT_S)
        with self._lock:
            if self._cached is not None:
                return RouterState(**vars(self._cached))
        return RouterState(production_version=None, window_id="redis-unavailable")

    def _refresh(self, done: threading.Event) -> None:
        try:
            for _ in range(3):  # again if the state changed while it was read
                if self._refresh_once():
                    return
        except Exception as exc:  # noqa: BLE001 - no state at all: the next request tries again
            logger.warning("neither redis nor the registry can be read: %s", exc)
        finally:
            with self._lock:
                self._reading = None
            done.set()

    def _refresh_once(self) -> bool:
        with self._lock:
            changes = self._changes
        try:
            state, generation = self._read()
        except Exception as exc:  # noqa: BLE001 - redis.RedisError, keep serving
            self._redis_failed(exc)
            return True
        state = self._reconcile(state, generation)
        with self._lock:
            self.counts["reads"] += 1
            if self._changes != changes:
                self._cached = self._cached or state  # better than nothing, and still dirty
                return False
            self._cached, self._generation = state, generation
            self._fetched_at, self._dirty, self._retry_at = time.monotonic(), False, 0.0
            return True

    def _redis_failed(self, exc: Exception) -> None:
        with self._lock:
            self.counts["errors"] += 1
            self._retry_at = time.monotonic() + self.retry_after_s
            if self._cached is not None:
                self.counts["stale_reads"] += 1
                logger.warning("redis unavailable, routing on the last known state: %s", exc)
                return
        logger.warning("redis unavailable and no state cached, serving production only: %s", exc)
        state = RouterState(production_version=self.registry.get_production(),
                            window_id="redis-unavailable")
        with self._lock:
            self._cached = self._cached or state

    def read_locked(self) -> RouterState:
        """The newest state, for the holder of the release lock: straight from Redis and the
        registry. If either cannot be read, the action is refused and not based on a guess."""
        try:
            state, generation = self._read()
            production = self.registry.get_production()
        except Exception as exc:  # noqa: BLE001
            with self._lock:
                self.counts["errors"] += 1
            raise RouterStoreUnavailable(
                f"the current router state or production version cannot be read: {exc}") from exc
        with self._lock:
            self._generation = generation
            self._changes += 1  # a cache read that began earlier must not undo this
        return _with_production(state, production) if production else state

    def _read(self) -> tuple[RouterState, int]:
        raw = self.client.get(self.key)
        if raw is None:
            # First replica up: seed from the registry. NX, so a racing replica's seed wins
            # and both read the same value back.
            seed = RouterState(production_version=self.registry.get_production(),
                               window_id=new_window_id())
            self.client.set(self.key, _state_to_json(seed, generation=0), nx=True)
            raw = self.client.get(self.key)
        data = json.loads(raw)
        return _state_from_dict(data), int(data.get("generation", 0))

    def _reconcile(self, state: RouterState, generation: int) -> RouterState:
        """The registry is the source of truth for production; the copy in Redis is a cache.
        This catches a state seeded before any model was registered and a promotion whose
        Redis write failed after the registry was updated. It is one primary key lookup
        per replica per cache TTL. The next locked write stores the corrected value."""
        if time.monotonic() >= self._registry_retry_at:
            try:
                production = self.registry.get_production()
                self._registry_seen = (production, generation) if production else None
            except Exception as exc:  # noqa: BLE001 - registry down: keep the known version
                self._registry_retry_at = time.monotonic() + self.retry_after_s
                logger.warning("registry unavailable, keeping the production version: %s", exc)
        seen = self._registry_seen
        # An older answer counts only as long as no admin has written since.
        return _with_production(state, seen[0]) if seen and seen[1] >= generation else state

    # ---- writes ---------------------------------------------------------------
    def put(self, state: RouterState) -> None:
        with self._lock:
            generation = self._generation + 1
        payload = _state_to_json(state, generation=generation, updated_by=self.replica_id)
        try:
            pipe = self.client.pipeline(transaction=True)
            pipe.set(self.key, payload)
            pipe.publish(self.channel, json.dumps({"generation": generation,
                                                   "replica": self.replica_id,
                                                   "instance": self.instance}))
            pipe.execute()
        except Exception as exc:  # noqa: BLE001
            with self._lock:
                self.counts["errors"] += 1
                self._dirty = True  # it may have been saved all the same
                self._changes += 1
            raise RouterStoreUnavailable(f"router state not saved, Redis unavailable: {exc}") from exc
        with self._lock:
            self._cached = RouterState(**vars(state))
            self._generation = generation
            self._changes += 1
            self._fetched_at, self._dirty, self._retry_at = time.monotonic(), False, 0.0

    @contextlib.contextmanager
    def release_lock(self) -> Iterator[None]:
        token = uuid.uuid4().hex
        try:
            acquired = self.client.set(self.lock_key, token, nx=True, px=self.lock_ttl_ms)
        except Exception as exc:  # noqa: BLE001
            raise RouterStoreUnavailable(f"release lock unavailable: {exc}") from exc
        if not acquired:
            raise ReleaseLockBusy("another promotion, rollback or router change is in progress")
        self._token = token
        try:
            yield
        finally:
            self._token = ""
            try:
                self._release(keys=[self.lock_key], args=[token])
            except Exception as exc:  # noqa: BLE001 - the PX expiry frees it anyway
                logger.warning("could not release %s (expires by itself): %s", self.lock_key, exc)

    def renew_lock(self) -> None:
        try:
            held = self._renew(keys=[self.lock_key], args=[self._token, self.lock_ttl_ms])
        except Exception as exc:  # noqa: BLE001
            raise RouterStoreUnavailable(f"release lock unavailable: {exc}") from exc
        if not held:
            raise ReleaseLockBusy("the release lock expired before the change was made; try again")

    # ---- invalidation ---------------------------------------------------------
    def _listen(self) -> None:
        backoff = 0.5
        while not self._stop.is_set():
            pubsub = None
            try:
                pubsub = self._pubsub_client.pubsub()
                pubsub.subscribe(self.channel)
                backoff = 0.5
                while not self._stop.is_set():
                    message = pubsub.get_message(timeout=1.0)
                    if not message:
                        continue
                    if message.get("type") == "subscribe":
                        # Confirmed by the server: from here no change can be missed.
                        # Changes made while disconnected are caught by a fresh read.
                        self._mark_dirty()
                        self._subscribed.set()
                    elif message.get("type") == "message" and not self._is_own(message):
                        self._invalidate()
            except Exception as exc:  # noqa: BLE001 - reconnect with backoff
                self._subscribed.clear()
                if not self._stop.is_set():
                    logger.warning("router pub/sub disconnected, retrying in %.1fs: %s",
                                   backoff, exc)
                    self._stop.wait(backoff)
                    backoff = min(backoff * 2, 10.0)
            finally:
                if pubsub is not None:
                    with contextlib.suppress(Exception):
                        pubsub.close()

    def _is_own(self, message: dict[str, Any]) -> bool:
        try:
            return json.loads(message["data"]).get("instance") == self.instance
        except (KeyError, TypeError, ValueError, AttributeError):
            return False

    def _mark_dirty(self) -> None:
        with self._lock:
            self._dirty = True
            self._changes += 1
            self._retry_at = 0.0  # Redis is there

    def _invalidate(self) -> None:
        self._mark_dirty()
        with self._lock:
            self.counts["invalidations"] += 1
        if self.on_change is not None:
            try:
                self.on_change(self.get(wait_s=5.0))
            except Exception:  # noqa: BLE001
                logger.exception("router change callback failed")

    def wait_subscribed(self, timeout_s: float = 5.0) -> bool:
        return self._subscribed.wait(timeout_s)

    def stats(self) -> dict[str, float]:
        with self._lock:
            return dict(self.counts)

    def close(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=3.0)
