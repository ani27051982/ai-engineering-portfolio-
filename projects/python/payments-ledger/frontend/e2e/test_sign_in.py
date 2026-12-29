# Every role signs in with a browser on the running stack, does what it may and is refused the
# rest, and a merchant's system never sees another merchant's payment.
#
#     docker compose up --build --detach --wait        # in the project's folder
#     python -m pip install -r requirements-e2e.txt && python -m playwright install chromium
#     python -m pytest e2e
#
# CHROME_PATH uses a browser that is already there instead of Playwright's own.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import os
import re
import uuid
from collections.abc import Callable, Iterator

import httpx
import pytest
from playwright.sync_api import Browser, Page, expect, sync_playwright

ADDRESS = os.environ.get("BASE_URL", "http://localhost:8080")
REALM = os.environ.get("REALM_URL", "http://localhost:8082/realms/payments-ledger-python")
PASSWORD = os.environ.get("TEST_PASSWORD", "payments-ledger-local")
BOOKS, CAFE = "acme-books", "nimbus-cafe"
SIGN_IN_PAGE = re.compile(re.escape(REALM) + ".*")

expect.set_options(timeout=15_000)  # Streamlit draws a page over a live connection, step by step


# ---- systems ------------------------------------------------------------------------------------
def system(client_id: str, secret: str) -> httpx.Client:
    answer = httpx.post(
        f"{REALM}/protocol/openid-connect/token",
        data={"grant_type": "client_credentials"},
        auth=(client_id, secret),
    )
    token = answer.raise_for_status().json()["access_token"]
    return httpx.Client(base_url=f"{ADDRESS}/api", headers={"Authorization": f"Bearer {token}"}, timeout=20)


def post(client: httpx.Client, path: str, body: dict, key: str | None = None) -> httpx.Response:
    return client.post(path, json=body, headers={"Idempotency-Key": key or str(uuid.uuid4())})


def payment(merchant_id: str = BOOKS) -> dict:
    return {"merchant_id": merchant_id, "amount": 4000, "currency": "USD", "capture": True}


@pytest.fixture(scope="session")
def robot() -> httpx.Client:
    client = system("demo-robot", "local-demo-robot-secret")
    for merchant_id in (BOOKS, CAFE):
        body = {"id": merchant_id, "name": merchant_id}
        assert post(client, "/v1/merchants", body).status_code in (201, 409)  # 409: it is there already
    return client


# ---- people -------------------------------------------------------------------------------------
@pytest.fixture(scope="session")
def browser() -> Iterator[Browser]:
    with sync_playwright() as p:
        found = p.chromium.launch(executable_path=os.environ.get("CHROME_PATH"))
        yield found
        found.close()


SignIn = Callable[..., Page]


@pytest.fixture
def sign_in(browser: Browser) -> Iterator[SignIn]:
    contexts = []

    def go(name: str, path: str = "/") -> Page:
        context = browser.new_context(base_url=ADDRESS)
        contexts.append(context)
        page = context.new_page()
        page.goto(path)  # nobody gets a page without a session: this leads to Keycloak
        page.get_by_label("Username or email").fill(name)
        page.get_by_role("textbox", name="Password").fill(PASSWORD)
        page.get_by_role("button", name="Sign In").click()
        page.wait_for_url(ADDRESS + path)
        return page

    yield go
    for context in contexts:
        context.close()


def ask(page: Page, method: str, path: str, forge: bool = False, **kwargs) -> int:
    """Calls the API with the cookies of the page, the way the page's own server does."""
    held = {c["name"]: c["value"] for c in page.context.cookies()}
    headers = {} if forge else {"X-XSRF-TOKEN": held["XSRF-TOKEN"]}
    headers |= {"Idempotency-Key": str(uuid.uuid4()), "Origin": ADDRESS} | kwargs.pop("headers", {})
    return httpx.request(method, f"{ADDRESS}/api{path}", cookies=held, headers=headers, **kwargs).status_code


def test_a_stranger_gets_no_page_and_no_answer(browser: Browser):
    page = browser.new_page()
    page.goto(f"{ADDRESS}/trial_balance")
    expect(page).to_have_url(SIGN_IN_PAGE)
    page.close()
    for path in ("/v1/me", "/v1/payments", "/v1/ledger/trial-balance", "/readyz"):
        assert httpx.get(f"{ADDRESS}/api{path}").status_code == 401, path


def test_signing_in_leads_back_to_the_page_and_no_token_reaches_the_browser(robot, sign_in: SignIn):
    page = sign_in("ava", "/trial_balance")
    expect(page.get_by_role("heading", name="Trial balance")).to_be_visible()
    expect(page.get_by_text("Ava Auditor")).to_be_visible()
    session = next(c for c in page.context.cookies() if c["name"] == "session")
    assert session["httpOnly"] and session["sameSite"] == "Lax"
    readable = page.evaluate("document.cookie + JSON.stringify({...localStorage, ...sessionStorage})")
    assert "session=" not in readable
    for text in (readable, page.content()):
        assert "eyJ" not in text  # every signed token starts like this


@pytest.mark.parametrize(
    ("name", "create", "refund", "upload", "merchant"),
    [
        ("ava", False, False, False, False),
        ("omar", True, False, False, False),
        ("fiona", False, True, True, False),
        ("adam", False, False, False, True),
        ("sam", True, True, True, False),
    ],
)
def test_everybody_may_do_what_their_roles_say(robot, sign_in: SignIn, name, create, refund, upload, merchant):
    page = sign_in(name, "/reconciliation")
    expect(page.get_by_label("open a stored report by id")).to_be_visible()
    expect(page.get_by_role("button", name="Reconcile", exact=True)).to_have_count(1 if upload else 0)
    # An unknown payment and a bad file: whoever is let in gets an answer about those.
    csv = {"content": "no settlement file", "headers": {"Content-Type": "text/csv"}}
    assert ask(page, "GET", "/v1/payments") == 200
    assert ask(page, "GET", "/v1/ledger/trial-balance") == 200
    assert ask(page, "POST", "/v1/payments", json=payment()) == (201 if create else 403)
    assert ask(page, "POST", "/v1/payments/none/void", json={}) == (404 if create else 403)
    assert ask(page, "POST", "/v1/payments/none/refunds", json={"amount": 1}) == (404 if refund else 403)
    assert ask(page, "POST", "/v1/reconciliations", **csv) == (400 if upload else 403)
    assert ask(page, "POST", "/v1/merchants", json={}) == (400 if merchant else 403)
    assert ask(page, "GET", "/metrics") == 404  # for the inside only, whoever asks


def test_an_account_without_a_role_gets_in_and_no_further(sign_in: SignIn):
    page = sign_in("nora")
    expect(page.get_by_text("Welcome, Nora Newcomer")).to_be_visible()
    assert ask(page, "GET", "/v1/payments") == 403


def test_finance_uploads_a_file_and_the_pages_say_who_did_what(robot, sign_in: SignIn):
    paid = post(robot, "/v1/payments", payment()).json()
    csv = (
        "processor_ref,payment_id,amount,currency,status,settled_at\n"
        f"{paid['processor_ref']},{paid['id']},4000,USD,SETTLED,2026-12-29T06:00:00Z\n"
    )
    page = sign_in("fiona", "/reconciliation")
    file = {"name": "day.csv", "mimeType": "text/csv", "buffer": csv.encode()}
    page.locator("input[type=file]").set_input_files(file)
    expect(page.get_by_text("day.csv")).to_be_visible()
    page.get_by_role("button", name="Reconcile", exact=True).click()
    expect(page.get_by_text("Reconciled 1 file rows; 1 payments settled.")).to_be_visible()
    history = robot.get(f"/v1/payments/{paid['id']}").json()["history"]
    assert [h["by"] for h in history] == ["demo-robot", "demo-robot", "demo-robot", "fiona"]
    report_id = page.get_by_text(re.compile("^Report [0-9a-f-]{36}")).inner_text().split()[1].strip(",")
    lookup = page.get_by_label("...or open a stored report by id")
    lookup.fill(report_id)
    lookup.press("Enter")
    expect(page.get_by_text("uploaded by fiona")).to_be_visible()


def test_another_site_cannot_make_a_change_for_somebody_who_is_signed_in(robot, sign_in: SignIn):
    page = sign_in("omar")
    assert ask(page, "POST", "/v1/payments", forge=True, json=payment()) == 403
    assert ask(page, "POST", "/v1/payments", json=payment()) == 201


def test_signing_out_ends_it_here_and_in_keycloak(sign_in: SignIn):
    page = sign_in("ava")
    old = {c["name"]: c["value"] for c in page.context.cookies()}
    page.get_by_role("link", name="Sign out").click()
    page.get_by_role("button", name="Sign out").click()
    expect(page.get_by_role("heading", name="You are signed out")).to_be_visible()
    # A copy of the cookie from before is worth nothing.
    assert httpx.get(f"{ADDRESS}/api/v1/me", cookies=old).status_code == 401
    page.get_by_role("link", name="Sign in again").click()
    expect(page.get_by_role("textbox", name="Password")).to_be_visible()  # Keycloak has forgotten them too


def test_a_merchant_never_sees_anothers_payment_even_with_a_repeated_key(robot):
    books, cafe = system(BOOKS, "local-merchant-secret"), system(CAFE, "local-merchant-secret")
    key = str(uuid.uuid4())
    first = post(books, "/v1/payments", payment(), key)
    assert first.status_code == 201
    paid = first.json()["id"]
    again = post(books, "/v1/payments", payment(), key)
    assert again.json()["id"] == paid and again.headers["Idempotent-Replayed"] == "true"

    stranger = post(cafe, "/v1/payments", payment(), key)
    assert stranger.status_code == 404 and paid not in stranger.text
    own = post(cafe, "/v1/payments", payment(CAFE), key)
    assert own.status_code == 201 and own.json()["id"] != paid

    assert cafe.get(f"/v1/payments/{paid}").status_code == 404
    assert {p["merchant_id"] for p in cafe.get("/v1/payments?limit=1000").json()["items"]} == {CAFE}
    assert cafe.get(f"/v1/payments?merchant_id={BOOKS}").json()["items"] == []
    # Its own payment, without the names of the people who work on it.
    assert all("by" not in step for step in books.get(f"/v1/payments/{paid}").json()["history"])
    for path in ("/v1/ledger/trial-balance", "/v1/accounts/x", "/v1/reconciliations/x"):
        assert books.get(path).status_code == 403, path
