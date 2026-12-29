# Runtime configuration read from environment variables, including the Kafka, Redis and
# Postgres TLS settings used by the cloud overlays.
#
# Author: Animesh Kumar Dubey

"""Settings for the API, the outbox relay and the statement consumer.

With none of ``DATABASE_URL``, ``REDIS_URL`` or ``KAFKA_BOOTSTRAP_SERVERS`` set, the service
runs in one process with in-memory stores. Each variable switches on one shared service.
"""

from __future__ import annotations

import os
import socket
from dataclasses import dataclass, field
from urllib.parse import parse_qs, urlparse

KAFKA_PROTOCOLS = ("PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL")
KAFKA_COMPRESSIONS = ("none", "gzip", "snappy", "lz4", "zstd")
KAFKA_SASL_MECHANISMS = ("PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512")


class ConfigError(ValueError):
    """A setting is missing or has a value the service cannot use."""


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw in (None, ""):
        return default
    try:
        return int(raw)
    except ValueError:
        raise ConfigError(f"{name} must be an integer, got {raw!r}") from None


def _env_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw in (None, ""):
        return default
    try:
        return float(raw)
    except ValueError:
        raise ConfigError(f"{name} must be a number, got {raw!r}") from None


def _env_str(name: str, default: str | None = None) -> str | None:
    raw = os.getenv(name)
    return raw.strip() if raw not in (None, "") and raw.strip() else default


def _env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw in (None, ""):
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def postgres_sslmode(url: str) -> str:
    """The sslmode a DATABASE_URL asks for ("prefer" when it names none, as libpq does).
    The URL reaches libpq unchanged; this helper only reports it for the startup log."""
    return parse_qs(urlparse(url).query).get("sslmode", ["prefer"])[0]


def redis_tls_options(url: str, ca_cert: str | None = None) -> dict[str, str]:
    """Extra redis-py options for REDIS_URL. ``rediss://`` turns on TLS with certificate
    verification; ``ca_cert`` is PEM text or the path of a PEM file for a private CA."""
    scheme = urlparse(url).scheme
    if scheme not in {"redis", "rediss"}:
        raise ConfigError(f"REDIS_URL must start with redis:// or rediss://, got {scheme!r}://")
    if scheme == "redis":
        return {}
    options = {"ssl_cert_reqs": "required"}
    if ca_cert:
        if "-----BEGIN" in ca_cert:
            options["ssl_ca_data"] = ca_cert
        else:
            options["ssl_ca_certs"] = ca_cert
    return options


@dataclass(frozen=True)
class KafkaSecurity:
    """PLAINTEXT locally; SASL_SSL with SCRAM (MSK) or PLAIN (Event Hubs, Managed Kafka) in
    the cloud. The password never appears in repr() or in error messages."""

    protocol: str = "PLAINTEXT"
    sasl_mechanism: str | None = None
    sasl_username: str | None = None
    sasl_password: str | None = field(default=None, repr=False)
    ssl_ca_location: str | None = None

    def validate(self) -> KafkaSecurity:
        if self.protocol not in KAFKA_PROTOCOLS:
            raise ConfigError(
                f"KAFKA_SECURITY_PROTOCOL must be one of {', '.join(KAFKA_PROTOCOLS)}, got {self.protocol!r}"
            )
        if self.protocol.startswith("SASL_"):
            if self.sasl_mechanism not in KAFKA_SASL_MECHANISMS:
                raise ConfigError(
                    f"KAFKA_SASL_MECHANISM must be one of {', '.join(KAFKA_SASL_MECHANISMS)} "
                    f"with {self.protocol}, got {self.sasl_mechanism!r}"
                )
            missing = [
                name
                for name, value in (
                    ("KAFKA_SASL_USERNAME", self.sasl_username),
                    ("KAFKA_SASL_PASSWORD", self.sasl_password),
                )
                if not value
            ]
            if missing:
                raise ConfigError(f"{self.protocol} with {self.sasl_mechanism} needs {' and '.join(missing)}")
        elif self.sasl_mechanism and self.sasl_mechanism not in KAFKA_SASL_MECHANISMS:
            raise ConfigError(
                f"KAFKA_SASL_MECHANISM must be one of {', '.join(KAFKA_SASL_MECHANISMS)}, got {self.sasl_mechanism!r}"
            )
        if self.ssl_ca_location and self.protocol not in {"SSL", "SASL_SSL"}:
            raise ConfigError("KAFKA_SSL_CA_LOCATION needs KAFKA_SECURITY_PROTOCOL SSL or SASL_SSL")
        return self

    def client_config(self) -> dict[str, str]:
        self.validate()
        conf = {"security.protocol": self.protocol}
        if self.protocol.startswith("SASL_"):
            conf["sasl.mechanism"] = str(self.sasl_mechanism)
            conf["sasl.username"] = str(self.sasl_username)
            conf["sasl.password"] = str(self.sasl_password)
        if self.ssl_ca_location:
            conf["ssl.ca.location"] = self.ssl_ca_location
        return conf

    @classmethod
    def from_env(cls) -> KafkaSecurity:
        mechanism = _env_str("KAFKA_SASL_MECHANISM")
        return cls(
            protocol=(_env_str("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT") or "PLAINTEXT").upper(),
            sasl_mechanism=mechanism.upper() if mechanism else None,
            sasl_username=_env_str("KAFKA_SASL_USERNAME"),
            sasl_password=os.getenv("KAFKA_SASL_PASSWORD") or None,
            ssl_ca_location=_env_str("KAFKA_SSL_CA_LOCATION"),
        )


OWN_COMPUTER = {"localhost", "127.0.0.1", "::1"}


@dataclass(frozen=True)
class SignIn:
    """The Keycloak realm whose tokens are accepted."""

    issuer: str  # the realm, as tokens name it
    audience: str  # the name of this API; tokens for any other project are refused
    jwks_uri: str  # where this process reads the public keys: in a cluster, Keycloak's own Service

    @classmethod
    def from_env(cls) -> SignIn | None:
        """None when neither OIDC_ISSUER_URI nor OIDC_AUDIENCE is set: sign-in is off."""
        issuer, audience = _env_str("OIDC_ISSUER_URI"), _env_str("OIDC_AUDIENCE")
        if not issuer and not audience:
            return None
        if not issuer or not audience:
            raise ConfigError("sign-in needs both OIDC_ISSUER_URI and OIDC_AUDIENCE")
        if _http_url("OIDC_ISSUER_URI", issuer) not in OWN_COMPUTER and not issuer.startswith("https://"):
            raise ConfigError("OIDC_ISSUER_URI must start with https, except on your own computer")
        jwks_uri = _env_str("OIDC_JWKS_URI") or f"{issuer}/protocol/openid-connect/certs"
        _http_url("OIDC_JWKS_URI", jwks_uri)
        return cls(issuer, audience, jwks_uri)


def _http_url(name: str, value: str) -> str:
    url = urlparse(value)
    if url.scheme not in ("http", "https") or not url.hostname:
        raise ConfigError(f"{name} must be an http or https address, got {value!r}")
    return url.hostname


@dataclass(frozen=True)
class Settings:
    # Who may call the API; None switches sign-in off, for this computer only
    sign_in: SignIn | None = None

    # Fees for merchants created without explicit values: 2.90 percent plus 30 minor units.
    default_fee_bps: int = 290
    default_fee_fixed: int = 30

    # The simulated processor (a labelled stand-in) declines amounts above this limit.
    processor_max_amount: int = 5_000_000

    # Idempotency keys: a completed response is replayed for 24 hours; a running request
    # renews its IN_PROGRESS row (for 20 lock timeouts at most), so one not renewed for the
    # lock timeout is assumed orphaned by a crash and may be taken over.
    idempotency_ttl_s: int = 86_400
    idempotency_lock_timeout_s: float = 30.0

    # PostgreSQL (system of record when DATABASE_URL is set)
    database_url: str | None = None
    db_pool_min: int = 1
    db_pool_max: int = 10
    db_pool_timeout_s: float = 3.0  # wait for a free connection, then 503
    db_migrate_on_start: bool = True

    # Redis: fast path for completed idempotent responses
    redis_url: str | None = None
    redis_key_prefix: str = "ledger-py:"
    redis_ca_cert: str | None = field(default=None, repr=False)

    # Kafka: payment events relayed from the outbox, merchant statement consumer
    kafka_bootstrap_servers: str | None = None
    kafka_enabled: bool = True
    kafka_client_id: str = "ledger-py"
    kafka_topic_prefix: str = "ledger-py"
    kafka_security: KafkaSecurity = field(default_factory=KafkaSecurity)
    kafka_create_topics: bool = False
    kafka_replication_factor: int = 1
    kafka_partitions: int = 6
    kafka_compression: str = "lz4"  # Azure Event Hubs accepts only gzip or none
    consumer_batch: int = 200
    max_attempts: int = 5
    retry_backoff_ms: int = 200
    retry_backoff_max_ms: int = 5_000
    publish_timeout_s: float = 10.0

    # Outbox relay inside the API process (a separate `python -m ledger.relay` also works)
    outbox_relay_enabled: bool = True
    outbox_relay_interval_s: float = 0.5
    outbox_batch: int = 200

    replica_id: str = field(default_factory=socket.gethostname)

    @property
    def kafka_on(self) -> bool:
        return bool(self.kafka_bootstrap_servers) and self.kafka_enabled

    @property
    def topic_payment_events(self) -> str:
        return f"{self.kafka_topic_prefix}.payment-events.v1"

    @property
    def topic_payment_events_dlt(self) -> str:
        return f"{self.kafka_topic_prefix}.payment-events.v1.dlt"

    @property
    def statements_group(self) -> str:
        return f"{self.kafka_topic_prefix}.merchant-statements"

    def validate(self) -> Settings:
        if not 0 <= self.default_fee_bps <= 10_000:
            raise ConfigError(f"DEFAULT_FEE_BPS must be 0..10000, got {self.default_fee_bps}")
        if self.default_fee_fixed < 0:
            raise ConfigError(f"DEFAULT_FEE_FIXED must be >= 0, got {self.default_fee_fixed}")
        if self.db_pool_timeout_s <= 0:
            raise ConfigError(f"DB_POOL_TIMEOUT_S must be positive, got {self.db_pool_timeout_s:g}")
        if self.idempotency_lock_timeout_s <= 0 or self.idempotency_ttl_s <= 0:
            raise ConfigError("IDEMPOTENCY_TTL_S and IDEMPOTENCY_LOCK_TIMEOUT_S must be positive")
        self.kafka_security.validate()
        if self.kafka_compression not in KAFKA_COMPRESSIONS:
            raise ConfigError(
                f"KAFKA_COMPRESSION must be one of {', '.join(KAFKA_COMPRESSIONS)}, got {self.kafka_compression!r}"
            )
        if self.kafka_replication_factor < 1:
            raise ConfigError(f"KAFKA_REPLICATION_FACTOR must be at least 1, got {self.kafka_replication_factor}")
        if self.redis_url:
            redis_tls_options(self.redis_url, self.redis_ca_cert)
        return self

    @classmethod
    def from_env(cls) -> Settings:
        d = cls()
        return cls(
            sign_in=SignIn.from_env(),
            default_fee_bps=_env_int("DEFAULT_FEE_BPS", d.default_fee_bps),
            default_fee_fixed=_env_int("DEFAULT_FEE_FIXED", d.default_fee_fixed),
            processor_max_amount=_env_int("PROCESSOR_MAX_AMOUNT", d.processor_max_amount),
            idempotency_ttl_s=_env_int("IDEMPOTENCY_TTL_S", d.idempotency_ttl_s),
            idempotency_lock_timeout_s=_env_float("IDEMPOTENCY_LOCK_TIMEOUT_S", d.idempotency_lock_timeout_s),
            database_url=_env_str("DATABASE_URL"),
            db_pool_min=_env_int("DB_POOL_MIN", d.db_pool_min),
            db_pool_max=_env_int("DB_POOL_MAX", d.db_pool_max),
            db_pool_timeout_s=_env_float("DB_POOL_TIMEOUT_S", d.db_pool_timeout_s),
            db_migrate_on_start=_env_bool("DB_MIGRATE_ON_START", d.db_migrate_on_start),
            redis_url=_env_str("REDIS_URL"),
            redis_key_prefix=_env_str("REDIS_KEY_PREFIX", d.redis_key_prefix) or d.redis_key_prefix,
            redis_ca_cert=_env_str("REDIS_CA_CERT"),
            kafka_bootstrap_servers=_env_str("KAFKA_BOOTSTRAP_SERVERS"),
            kafka_enabled=_env_bool("KAFKA_ENABLED", d.kafka_enabled),
            kafka_client_id=_env_str("KAFKA_CLIENT_ID", d.kafka_client_id) or d.kafka_client_id,
            kafka_topic_prefix=_env_str("KAFKA_TOPIC_PREFIX", d.kafka_topic_prefix) or d.kafka_topic_prefix,
            kafka_security=KafkaSecurity.from_env(),
            kafka_create_topics=_env_bool("KAFKA_CREATE_TOPICS", d.kafka_create_topics),
            kafka_replication_factor=_env_int("KAFKA_REPLICATION_FACTOR", d.kafka_replication_factor),
            kafka_partitions=_env_int("KAFKA_PARTITIONS", d.kafka_partitions),
            kafka_compression=(_env_str("KAFKA_COMPRESSION") or d.kafka_compression).lower(),
            consumer_batch=_env_int("KAFKA_CONSUMER_BATCH", d.consumer_batch),
            max_attempts=_env_int("KAFKA_MAX_ATTEMPTS", d.max_attempts),
            retry_backoff_ms=_env_int("KAFKA_RETRY_BACKOFF_MS", d.retry_backoff_ms),
            retry_backoff_max_ms=_env_int("KAFKA_RETRY_BACKOFF_MAX_MS", d.retry_backoff_max_ms),
            publish_timeout_s=_env_float("KAFKA_PUBLISH_TIMEOUT_S", d.publish_timeout_s),
            outbox_relay_enabled=_env_bool("OUTBOX_RELAY_ENABLED", d.outbox_relay_enabled),
            outbox_relay_interval_s=_env_float("OUTBOX_RELAY_INTERVAL_S", d.outbox_relay_interval_s),
            outbox_batch=_env_int("OUTBOX_BATCH", d.outbox_batch),
            replica_id=_env_str("REPLICA_ID") or _env_str("HOSTNAME") or d.replica_id,
        ).validate()
