# Sign-in: every route with every role, whose tokens are taken, what happens while Keycloak is
# away, who did what, and that one merchant never sees another's payment.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import asyncio
import json
import time
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from ledger import auth
from ledger.api import create_app
from ledger.auth import (
    LOCAL,
    MERCHANT,
    PEOPLE,
    SigningKeys,
    load_permissions,
    parse_permissions,
    require_every_route,
    token_check,
)
from ledger.config import ConfigError, SignIn
from ledger.errors import ProblemError

from ..conftest import Api, make_runtime
from ..realm import AUDIENCE, ROLES, Realm, bearer

TABLE = load_permissions()


@pytest.fixture(scope="module")
def shared_realm():
    realm = Realm()
    yield realm
    realm.close()


@pytest.fixture
def realm():
    realm = Realm()
    yield realm
    realm.close()


@pytest.fixture(scope="module")
def app(shared_realm):
    runtime = make_runtime(sign_in=shared_realm.sign_in)
    return Api(TestClient(create_app(runtime, start_relay=False), raise_server_exceptions=False), runtime)


@pytest.fixture
def send(app):
    """send(token, path, body, key=...) with an Idempotency-Key."""

    def post(token, path, body, key=None, **kwargs):
        return app.post(path, body, key=key, headers=bearer(token), **kwargs)

    return post


@pytest.fixture
def read(app):
    return lambda token, path, **params: app.client.get(path, params=params or None, headers=bearer(token))


# ---- the table ----------------------------------------------------------------------------------
def answer(app, route, headers):
    """An empty request, so whoever is let in gets a 200, a 4xx about the request or a 404."""
    method, path = route.split(" ")
    return app.client.request(method, path.replace("{}", "nothing"), headers=headers).status_code


@pytest.mark.parametrize("route", TABLE)
def test_lets_in_the_roles_of_the_table_and_nobody_else(app, shared_realm, route):
    rule = TABLE[route]
    for role in ROLES:
        status = answer(app, route, bearer(shared_realm.person("tester", role)))
        if rule.open or not rule.roles or role in rule.roles:
            assert status in (200, 400, 404, 415), (route, role)
        else:
            assert status == 403, (route, role)
    newcomer = answer(app, route, bearer(shared_realm.person("newcomer")))
    assert newcomer == (403 if rule.roles else 200), route


@pytest.mark.parametrize("route", TABLE)
def test_a_route_behind_sign_in_needs_a_good_token(app, shared_realm, route):
    everything = {"preferred_username": "ava", "roles": list(ROLES)}
    bad = [
        {},
        {"Authorization": "Basic YTpi"},
        bearer("not-a-token"),
        bearer(shared_realm.token(**everything, exp=int(time.time()) - 60)),
        bearer(shared_realm.token(**everything, aud="order-saga-api")),
    ]
    for headers in bad:
        assert answer(app, route, headers) == (200 if TABLE[route].open else 401), (route, headers)


def test_a_refusal_is_a_problem_that_says_what_is_missing(app, shared_realm):
    r = app.client.get("/v1/payments")
    assert r.status_code == 401 and r.headers["content-type"] == "application/problem+json"
    assert r.headers["WWW-Authenticate"] == "Bearer" and r.headers["X-Request-ID"]
    assert r.json()["code"] == "unauthenticated" and r.json()["detail"] == "sign in first"
    stale = app.client.get("/v1/payments", headers=bearer("stale"))
    assert stale.json()["detail"] == "the sign-in has ended or is not valid; sign in again"
    omar = bearer(shared_realm.person("omar", "payments-operator"))
    refund = app.client.post("/v1/payments/x/refunds", headers=omar)
    assert refund.status_code == 403 and refund.json()["code"] == "forbidden"
    assert refund.json()["detail"] == "this needs one of these roles: finance, merchant"


def test_a_route_that_is_missing_in_the_table_stops_the_start(app):
    routes = app.client.app.routes
    require_every_route(routes, TABLE)
    without = {route: rule for route, rule in TABLE.items() if route != "GET /v1/payments/{}"}
    with pytest.raises(RuntimeError, match="GET /v1/payments/{payment_id} has no line in permissions.json"):
        require_every_route(routes, without)
    # A route that the check cannot stand in front of must be one that anybody may use.
    mounted = SimpleNamespace(path="/v1/payments", methods={"GET"})
    with pytest.raises(RuntimeError, match="GET /v1/payments"):
        require_every_route([mounted], TABLE)


@pytest.mark.parametrize("allow", ["everyone", ["auditr"], []])
def test_a_broken_table_stops_the_start(allow):
    with pytest.raises(ValueError, match="permissions.json"):
        parse_permissions({"roles": {"auditor": ""}, "routes": [{"route": "GET /x", "allow": allow}]})


def test_the_java_ledger_holds_the_same_table():
    here = auth.PERMISSIONS_FILE
    other = here.parents[2] / "java" / here.parent.name / here.name
    if not other.exists():
        pytest.skip("a copy of this project alone has no Java ledger beside it")
    assert other.read_text(encoding="utf-8") == here.read_text(encoding="utf-8")


# ---- the token ----------------------------------------------------------------------------------
def checked(realm, token, keys=None):
    return asyncio.run(token_check(realm.sign_in, keys)(f"Bearer {token}"))


def refused(realm, token, keys=None):
    with pytest.raises(ProblemError) as exc:
        checked(realm, token, keys)
    return exc.value


def test_reads_the_caller_from_the_token(realm):
    fiona = checked(realm, realm.person("fiona", "finance", "auditor", "second-step"))
    assert (fiona.id, fiona.name, fiona.full_name) == ("id-of-fiona", "fiona", "fiona Test")
    assert fiona.roles == {"finance", "auditor"} and fiona.may_know("any-shop")
    shop = checked(realm, realm.merchant("nimbus-cafe"))
    assert (shop.name, shop.full_name, shop.merchant_id) == ("nimbus-cafe", "nimbus-cafe", "nimbus-cafe")
    assert shop.may_know("nimbus-cafe") and not shop.may_know("acme-books") and not shop.may_know(None)
    assert checked(realm, realm.token(preferred_username="x", roles="admin")).roles == frozenset()


def test_refuses_every_token_that_is_not_for_this_api(realm):
    stranger = Realm()
    stranger.server.server_close()
    good = {"preferred_username": "ava"}
    for token in (
        realm.token(**good, exp=int(time.time()) - 10),
        realm.token(**{**good, "exp": None}),
        realm.token(**{**good, "aud": None}),
        realm.token(**good, aud="order-saga-api"),
        realm.token(**good, iss="https://elsewhere.example"),
        realm.token(**good, sub=""),
        realm.token(**{**good, "sub": None}),
        realm.token(preferred_username=" "),
        realm.token(),
        stranger.token(**good, iss=realm.issuer),  # the right names in it, but signed by somebody else
        "not-a-token",
    ):
        assert refused(realm, token).status == 401, token


class Clock:
    now = 0.0

    def __call__(self) -> float:
        return self.now


def test_the_last_keys_go_on_working_while_keycloak_is_away(realm):
    clock = Clock()
    keys = SigningKeys(realm.sign_in.jwks_uri, now=clock)
    token = realm.person("ava", "auditor")
    checked(realm, token, keys)
    realm.away = True
    clock.now = auth.KEYS_KEPT_S + 1  # the keys are due to be read again
    for _ in range(5):
        assert checked(realm, token, keys).name == "ava"
    assert realm.asked == 2  # and Keycloak is left in peace for a while


def test_a_new_key_is_fetched_when_a_token_names_it(realm):
    clock = Clock()
    keys = SigningKeys(realm.sign_in.jwks_uri, now=clock)
    checked(realm, realm.person("ava"), keys)
    realm.change_key("second")
    token = realm.person("ava")
    assert refused(realm, token, keys).status == 401  # asked a moment ago
    clock.now = auth.KEYCLOAK_REST_S
    assert checked(realm, token, keys).name == "ava"


def test_without_any_key_sign_in_is_unavailable(realm):
    realm.away = True
    problem = refused(realm, realm.person("ava", "auditor"))
    assert problem.status == 503 and problem.code == "sign_in_unavailable"
    assert problem.headers["Retry-After"] == "10"


# ---- who did what -------------------------------------------------------------------------------
@pytest.fixture
def shops(app, shared_realm, send):
    """Two merchants of their own for each test."""
    n = next(Api._keys)
    ids = (f"books-{n}", f"cycles-{n}")
    for merchant_id in ids:
        body = {"id": merchant_id, "name": merchant_id}
        assert send(shared_realm.person("adam", "admin"), "/v1/merchants", body).status_code == 201
    return ids


def payment(merchant_id):
    return {"merchant_id": merchant_id, "amount": 1000, "currency": "USD"}


def test_every_step_keeps_who_did_it(app, shared_realm, send, read, shops):
    books, _ = shops
    shop, omar = shared_realm.merchant(books), shared_realm.person("omar", "payments-operator")
    fiona, ava = shared_realm.person("fiona", "finance"), shared_realm.person("ava", "auditor")
    paid = send(shop, "/v1/payments", payment(books)).json()
    path = f"/v1/payments/{paid['id']}"
    captured = send(omar, f"{path}/capture", {})
    assert captured.status_code == 200 and "by" not in captured.text
    csv = "processor_ref,payment_id,amount,currency,status,settled_at\n"
    csv += f"{paid['processor_ref']},{paid['id']},1000,USD,SETTLED,2026-12-29T23:00:00Z\n"
    report = app.client.post(
        "/v1/reconciliations",
        content=csv,
        headers={**bearer(fiona), "Idempotency-Key": f"recon-{books}", "Content-Type": "text/csv"},
    )
    assert report.status_code == 201
    assert send(fiona, f"{path}/refunds", {"amount": 100}).status_code == 201

    history = read(ava, path).json()["history"]
    assert [(h["event_type"], h["by"]) for h in history] == [
        ("payment.created", books),
        ("payment.authorized", books),
        ("payment.captured", "omar"),
        ("payment.settled", "fiona"),
        ("payment.partially_refunded", "fiona"),
    ]
    assert read(ava, f"/v1/reconciliations/{report.json()['id']}").json()["by"] == "fiona"
    # The merchant sees its payment, but not the names of the people who work on it.
    own = read(shop, path)
    assert own.status_code == 200 and own.json()["state"] == "PARTIALLY_REFUNDED"
    assert all("by" not in h for h in own.json()["history"])


def test_another_merchants_payment_does_not_exist(shared_realm, send, read, shops):
    books, cycles = shops
    shop, other = shared_realm.merchant(books), shared_realm.merchant(cycles)
    theirs = send(shop, "/v1/payments", payment(books), key=f"same-{books}").json()
    unknown = read(other, "/v1/payments/nope").json()["detail"].replace("nope", theirs["id"])
    for step in ("capture", "void", "refunds"):
        r = send(other, f"/v1/payments/{theirs['id']}/{step}", {} if step == "void" else {"amount": 1})
        assert r.status_code == 404 and r.json()["detail"] == unknown
    r = read(other, f"/v1/payments/{theirs['id']}")
    assert r.status_code == 404 and r.json()["detail"] == unknown
    assert read(other, "/v1/payments").json()["count"] == 0
    assert read(other, "/v1/payments", merchant_id=books).json()["count"] == 0
    assert read(other, "/v1/payments", merchant_id=cycles).json()["count"] == 0
    assert [p["id"] for p in read(shop, "/v1/payments").json()["items"]] == [theirs["id"]]

    # The same request with the same key: its owner gets the stored answer, another merchant gets nothing.
    replay = send(shop, "/v1/payments", payment(books), key=f"same-{books}")
    assert replay.status_code == 201 and replay.headers["Idempotent-Replayed"] == "true"
    r = send(other, "/v1/payments", payment(books), key=f"same-{books}")
    assert r.status_code == 404 and "Idempotent-Replayed" not in r.headers
    assert r.json()["detail"] == f"merchant {books} does not exist" and theirs["id"] not in r.text
    # And the same key for its own payment starts a payment of its own.
    mine = send(other, "/v1/payments", payment(cycles), key=f"same-{books}")
    assert mine.status_code == 201 and mine.json()["id"] != theirs["id"]


def test_a_merchants_token_that_names_no_merchant_sees_nothing(shared_realm, send, read, shops):
    books, _ = shops
    assert send(shared_realm.merchant(books), "/v1/payments", payment(books)).status_code == 201
    lost = shared_realm.person("lost", "merchant")
    assert read(lost, "/v1/payments").json()["count"] == 0
    assert send(lost, "/v1/payments", payment(books)).status_code == 404


def test_a_stored_answer_needs_the_role_too(shared_realm, send, shops):
    books, _ = shops
    omar, ava = shared_realm.person("omar", "payments-operator"), shared_realm.person("ava", "auditor")
    assert send(omar, "/v1/payments", payment(books), key=f"role-{books}").status_code == 201
    r = send(ava, "/v1/payments", payment(books), key=f"role-{books}")
    assert r.status_code == 403 and "Idempotent-Replayed" not in r.headers


def test_tells_who_is_signed_in(shared_realm, read):
    assert read(shared_realm.person("sam", "payments-operator", "finance"), "/v1/me").json() == {
        "sign_in": True,
        "name": "sam",
        "full_name": "sam Test",
        "roles": ["finance", "payments-operator"],
        "merchant_id": None,
    }
    assert read(shared_realm.merchant("acme-books"), "/v1/me").json()["merchant_id"] == "acme-books"


# ---- without sign-in ----------------------------------------------------------------------------
def test_without_sign_in_everybody_is_the_local_user(api, merchant):
    me = api.get("/v1/me").json()
    assert me["sign_in"] is False and me["name"] == "local" and set(me["roles"]) == LOCAL.roles
    paid = api.payment(100)
    assert {h["by"] for h in api.get(f"/v1/payments/{paid['id']}").json()["history"]} == {"local"}


@pytest.mark.parametrize(("host", "status"), [("127.0.0.1", 200), ("::1", 200), ("192.0.2.7", 403)])
def test_without_sign_in_only_this_computer_gets_an_answer(runtime, host, status):
    client = TestClient(create_app(runtime, start_relay=False), client=(host, 50000))
    assert client.get("/v1/payments").status_code == status
    assert client.get("/healthz").status_code == 200


def test_a_real_database_needs_sign_in(runtime):
    runtime.store.kind = "postgres"
    with pytest.raises(ConfigError, match="sign-in must be on"):
        create_app(runtime, start_relay=False)


def test_sign_in_settings_come_whole_or_not_at_all(monkeypatch):
    def load(**env):
        for name in ("OIDC_ISSUER_URI", "OIDC_AUDIENCE", "OIDC_JWKS_URI"):
            monkeypatch.delenv(name, raising=False)
        for name, value in env.items():
            monkeypatch.setenv(name, value)
        return SignIn.from_env()

    issuer = "https://id.example/realms/x"
    assert load() is None
    assert load(OIDC_ISSUER_URI=issuer, OIDC_AUDIENCE=AUDIENCE).jwks_uri == f"{issuer}/protocol/openid-connect/certs"
    assert load(OIDC_ISSUER_URI="http://localhost:8082/realms/x", OIDC_AUDIENCE=AUDIENCE) is not None
    inside = "http://keycloak.identity/certs"
    assert load(OIDC_ISSUER_URI=issuer, OIDC_AUDIENCE=AUDIENCE, OIDC_JWKS_URI=inside).jwks_uri == inside
    for env, message in (
        ({"OIDC_ISSUER_URI": issuer}, "both"),
        ({"OIDC_AUDIENCE": AUDIENCE}, "both"),
        ({"OIDC_ISSUER_URI": "http://id.example/x", "OIDC_AUDIENCE": AUDIENCE}, "https"),
        ({"OIDC_ISSUER_URI": "id.example", "OIDC_AUDIENCE": AUDIENCE}, "OIDC_ISSUER_URI must be"),
        ({"OIDC_ISSUER_URI": issuer, "OIDC_AUDIENCE": AUDIENCE, "OIDC_JWKS_URI": "keycloak/certs"}, "OIDC_JWKS_URI"),
    ):
        with pytest.raises(ConfigError, match=message):
            load(**env)


def test_the_table_is_plain_json():
    assert (
        set(json.loads(auth.PERMISSIONS_FILE.read_text(encoding="utf-8"))["roles"]) == set(ROLES) == PEOPLE | {MERCHANT}
    )
