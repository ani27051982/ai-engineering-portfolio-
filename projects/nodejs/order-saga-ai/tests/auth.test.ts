// Tests for sign-in: every route with every role, bad tokens, whose orders and
// decisions are whose, and Keycloak being away.
//
// Author: Animesh Kumar Dubey

import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { DatabaseSync } from "node:sqlite";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { FastifyInstance } from "fastify";
import { SignJWT, exportJWK, generateKeyPair, type JWTPayload } from "jose";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { PERMISSIONS, ROLES, actorFrom, guard, signingKeys, tokenCheck, type Role } from "../src/auth.js";
import { NoCache } from "../src/cache.js";
import { checkOpenDoors, loadSettings } from "../src/config.js";
import { buildServer } from "../src/server.js";
import { SqliteStore, openDb } from "../src/store/sqlite.js";
import { failing } from "./compensation.scenarios.js";
import { ADDRESS, makeSystem, orderInput } from "./helpers.js";

const ISSUER = "https://sign-in.example.test/realms/order-saga";
const AUDIENCE = "order-saga-api";
type Keys = Awaited<ReturnType<typeof generateKeyPair>>;

let keys: Keys;
let strangersKeys: Keys;
/** Stands in for Keycloak's address with the public keys. */
let keycloak: Server;
let answer: { status: number; body: string } = { status: 200, body: "" };
let asked = 0;
let jwksUri = "";

const jwks = async (...pairs: [string, Keys][]) =>
  JSON.stringify({ keys: await Promise.all(pairs.map(async ([kid, k]) => ({ ...(await exportJWK(k.publicKey)), kid, alg: "RS256", use: "sig" }))) });

beforeAll(async () => {
  keys = await generateKeyPair("RS256");
  strangersKeys = await generateKeyPair("RS256");
  answer = { status: 200, body: await jwks(["k1", keys]) };
  keycloak = createServer((_req, res) => {
    asked++;
    res.writeHead(answer.status, { "content-type": "application/json" }).end(answer.body);
  });
  await new Promise<void>((done) => keycloak.listen(0, "127.0.0.1", done));
  jwksUri = `http://127.0.0.1:${(keycloak.address() as AddressInfo).port}/certs`;
});
afterAll(() => new Promise((done) => keycloak.close(done)));

interface TokenOptions {
  issuer?: string;
  audience?: string;
  expires?: string | number;
  key?: Keys;
  kid?: string;
  claims?: JWTPayload;
}

async function token(name: string, roles: readonly string[], options: TokenOptions = {}): Promise<string> {
  const jwt = new SignJWT({ preferred_username: name, name: `${name} Test`, roles, sub: `id-${name}`, ...options.claims })
    .setProtectedHeader({ alg: "RS256", kid: options.kid ?? "k1" })
    .setIssuer(options.issuer ?? ISSUER)
    .setAudience(options.audience ?? AUDIENCE)
    .setIssuedAt();
  if (options.expires !== 0) jwt.setExpirationTime(options.expires ?? "5m");
  return `Bearer ${await jwt.sign((options.key ?? keys).privateKey)}`;
}

let app: FastifyInstance | null = null;
afterEach(async () => {
  await app?.close();
  app = null;
});

async function setup(options: Parameters<typeof makeSystem>[0] = {}) {
  const made = await makeSystem(options);
  const server = buildServer(made.system, { authenticate: tokenCheck({ issuer: ISSUER, audience: AUDIENCE, jwksUri }) });
  app = server;
  const call = (method: "GET" | "POST" | "HEAD", url: string, authorization?: string, payload?: object, headers: Record<string, string> = {}) =>
    server.inject({ method, url, headers: { ...headers, ...(authorization ? { authorization } : {}) }, ...(payload ? { payload } : {}) });
  const order = (authorization: string, key: string, overrides = {}) => call("POST", "/orders", authorization, orderInput(overrides), { "idempotency-key": key });
  return { ...made, app: server, call, order };
}

describe("the permission table", () => {
  // The table as people agreed on it, written out again so that a change of the code's table needs a change here too.
  const may: Record<string, Role[]> = {
    "GET /status": ["viewer", "order-desk", "reviewer", "operator"],
    "GET /orders": ["viewer", "order-desk", "reviewer", "operator", "shop"],
    "GET /orders/:id": ["viewer", "order-desk", "reviewer", "operator", "shop"],
    "POST /orders": ["order-desk", "shop"],
    "GET /catalog": ["viewer", "order-desk", "reviewer", "operator"],
    "GET /agent/decisions": ["viewer", "order-desk", "reviewer", "operator"],
    "GET /reviews": ["reviewer"],
    "POST /reviews/:id/resolve": ["reviewer"],
    "GET /dead-letters": ["operator"],
    "POST /dead-letters/:id/replay": ["operator"],
    "GET /messaging/stats": ["operator"],
  };
  const open = ["GET /health", "GET /live"];

  it("names every route that the server has, and no other", async () => {
    const { app } = await setup();
    const routes: string[] = [];
    for (const [entry] of Object.entries(PERMISSIONS)) {
      const [method, url] = entry.split(" ") as [string, string];
      expect(app.hasRoute({ method: method as "GET", url }), entry).toBe(true);
      routes.push(entry);
    }
    expect(routes.sort()).toEqual([...Object.keys(may), ...open, "GET /me"].sort());
  });

  it("stops the server when a route has no entry", async () => {
    const { app } = await setup();
    expect(() => app.get("/orders/:id/refund", async () => "open")).toThrow("GET /orders/:id/refund has no entry in PERMISSIONS");
  });

  it.each(Object.entries(may))("%s: the agreed roles and nobody else", async (entry, allowed) => {
    const { call } = await setup();
    const [method, path] = entry.split(" ") as ["GET" | "POST", string];
    const url = path.replace(":id", "1");
    for (const role of ROLES) {
      const status = (await call(method, url, await token("t", [role]))).statusCode;
      if (allowed.includes(role)) expect([200, 400, 404], `${role} ${entry}`).toContain(status);
      else expect(status, `${role} ${entry}`).toBe(403);
    }
    expect((await call(method, url, await token("t", ["second-step", "admin"]))).statusCode, "roles of no meaning here").toBe(403);
    expect((await call(method, url, await token("t", []))).statusCode, "no role").toBe(403);
    expect((await call(method, url)).statusCode, "no sign-in").toBe(401);
    expect((await call(method, url, await token("t", allowed, { expires: "-1m" }))).statusCode, "ended").toBe(401);
    expect((await call(method, url, await token("t", allowed, { audience: "ledger-api" }))).statusCode, "another project's token").toBe(401);
  });

  it("leaves the probes open, says who is signed in, and treats HEAD like GET", async () => {
    const { call } = await setup();
    for (const entry of open) expect((await call("GET", entry.split(" ")[1]!)).statusCode).toBe(200);
    expect((await call("GET", "/me")).statusCode).toBe(401);
    expect((await call("GET", "/me", await token("newcomer", []))).json()).toEqual({ signIn: true, name: "newcomer", fullName: "newcomer Test", roles: [] });
    expect((await call("HEAD", "/orders")).statusCode).toBe(401);
    expect((await call("HEAD", "/orders", await token("vera", ["viewer"]))).statusCode).toBe(200);
    expect((await call("GET", "/nothing-here")).statusCode).toBe(404);
    const status = await call("GET", "/status", await token("vera", ["viewer"]));
    expect(status.json()).toEqual((await call("GET", "/health")).json());
  });
});

describe("tokens", () => {
  it("refuses forged and unusable ones, and says why in the header", async () => {
    const { call } = await setup();
    const roles = ["viewer"];
    const none = `Bearer ${[{ alg: "none" }, { sub: "x", iss: ISSUER, aud: AUDIENCE, roles }].map((p) => Buffer.from(JSON.stringify(p)).toString("base64url")).join(".")}.`;
    const real = await token("vera", roles);
    const bad: Record<string, string> = {
      "another key": await token("vera", roles, { key: strangersKeys }),
      "an unknown key id": await token("vera", roles, { kid: "k9", key: strangersKeys }),
      "another realm": await token("vera", roles, { issuer: "https://sign-in.example.test/realms/other" }),
      "no end": await token("vera", roles, { expires: 0 }),
      "no signature": none,
      "a changed payload": real.replace(/\.([^.]+)\./, (_all, part: string) => `.${part.slice(0, -4)}AAAA.`),
      "no name": await token("vera", roles, { claims: { preferred_username: 7 as never } }),
      "no account": await token("vera", roles, { claims: { sub: "" } }),
      "not a token": "Bearer abc",
      "a password": "Basic dmVyYTp2ZXJh",
      "two parts": "Bearer a b",
    };
    for (const [what, authorization] of Object.entries(bad)) {
      const res = await call("GET", "/orders", authorization);
      expect(res.statusCode, what).toBe(401);
      expect(res.headers["www-authenticate"], what).toBe("Bearer");
      expect(res.json().error, what).toMatch(/sign in|token does not say/);
    }
    expect((await call("GET", "/orders", real)).statusCode).toBe(200);
  });

  it("knows a system by its client name, and takes roles from a proper list only", () => {
    const shop = { sub: "1", preferred_username: "service-account-demo-shop", roles: ["shop", "root", 5] };
    expect(actorFrom(shop)).toEqual({ id: "1", name: "demo-shop", fullName: "demo-shop", roles: ["shop"] });
    expect(actorFrom({ sub: "1", preferred_username: "vera", name: "Vera", roles: "reviewer" }).roles).toEqual([]);
  });

  it("goes on with the keys it has while Keycloak is away, asks again later, and takes a new key", async () => {
    let clock = 1_000_000;
    const get = signingKeys(jwksUri, () => clock);
    const check = tokenCheck({ issuer: ISSUER, audience: AUDIENCE, jwksUri }, get);
    const good = answer;
    const newKeys = await generateKeyPair("RS256");
    try {
      answer = { status: 503, body: "" };
      await expect(check(await token("vera", ["viewer"]))).rejects.toMatchObject({ status: 503 });
      answer = { status: 200, body: "{}" };
      await expect(check(await token("vera", ["viewer"]))).rejects.toMatchObject({ status: 503 });
      answer = good;
      await expect(check(await token("vera", ["viewer"]))).resolves.toMatchObject({ name: "vera" });

      // A key that nobody knows makes it ask, so here it learns that Keycloak is away.
      answer = { status: 500, body: "" };
      const reread = tokenCheck({ issuer: ISSUER, audience: AUDIENCE, jwksUri }, signingKeysThatAge(jwksUri, () => clock));
      answer = good;
      await reread(await token("vera", ["viewer"]));
      answer = { status: 500, body: "" };
      asked = 0;
      await expect(reread(await token("vera", ["viewer"]))).resolves.toMatchObject({ name: "vera" });
      expect(asked).toBe(1);
      await expect(reread(await token("vera", ["viewer"]))).resolves.toMatchObject({ name: "vera" });
      expect(asked).toBe(1);

      // Keycloak is back with another key. The old one is gone, and so is what it signed.
      clock += 11_000;
      answer = { status: 200, body: await jwks(["k2", newKeys]) };
      await expect(reread(await token("vera", ["viewer"], { key: newKeys, kid: "k2" }))).resolves.toMatchObject({ name: "vera" });
      await expect(reread(await token("vera", ["viewer"]))).rejects.toMatchObject({ status: 401 });
    } finally {
      answer = good;
    }
  });

  /** The same, but it reads the keys again on every call, as after ten minutes. */
  const signingKeysThatAge = (url: string, now: () => number) => signingKeys(url, now, 0);

  it("answers 503 and not 401 when nobody can be checked", async () => {
    const { call } = await setup();
    const good = answer;
    answer = { status: 502, body: "" };
    try {
      const res = await call("GET", "/orders", await token("vera", ["viewer"]));
      expect(res.statusCode).toBe(503);
      expect(res.headers["retry-after"]).toBe("10");
      expect((await call("GET", "/orders")).statusCode).toBe(401);
    } finally {
      answer = good;
    }
  });

  it("does not hide a mistake of ours behind a sign-in error", async () => {
    const { system } = await makeSystem();
    const { default: Fastify } = await import("fastify");
    const broken = Fastify();
    broken.decorateRequest("otelSpan", null);
    guard(broken, () => Promise.reject(new Error("bug")));
    broken.get("/orders", async () => "never");
    expect((await broken.inject("/orders")).statusCode).toBe(500);
    await system.close();
  });
});

describe("who did it", () => {
  it("keeps who placed an order, shows it, and gives every account its own Idempotency-Keys", async () => {
    const { order, call, system } = await setup();
    const [olga, omar] = [await token("olga", ["order-desk"]), await token("omar", ["order-desk"])];
    const first = await order(olga, "same-key");
    expect(first.statusCode).toBe(201);
    const second = await order(omar, "same-key");
    expect(second.statusCode).toBe(201);
    expect(second.json().orderId).not.toBe(first.json().orderId);
    expect((await order(olga, "same-key")).json().orderId).toBe(first.json().orderId);
    const seen = (await call("GET", `/orders/${first.json().orderId}`, omar)).json();
    expect(seen.placedBy).toBe("olga");
    expect(JSON.stringify(seen)).not.toContain("id-olga");
    expect((await system.store.orders.get(first.json().orderId))!.placedBy).toEqual({ id: "id-olga", name: "olga" });
  });

  it("shows a shop its own orders and nothing else, and does not say that others exist", async () => {
    const { order, call } = await setup();
    const shop = await token("service-account-demo-shop", ["shop"]);
    const rival = await token("service-account-rival", ["shop"]);
    const mine = (await order(shop, "s-1")).json().orderId;
    const theirs = (await order(rival, "s-1")).json().orderId;
    const desk = (await order(await token("olga", ["order-desk"]), "o-1")).json().orderId;
    const ids = async (who: string, query = "") => (await call("GET", `/orders${query}`, who)).json().orders.map((o: { id: string }) => o.id);
    expect(await ids(shop)).toEqual([mine]);
    expect(await ids(shop, "?status=processing")).toEqual([mine]);
    expect(await ids(shop, "?status=completed")).toEqual([]);
    expect(await ids(await token("vera", ["viewer"]))).toHaveLength(3);
    expect((await call("GET", `/orders/${mine}`, shop)).json().placedBy).toBe("demo-shop");
    const missing = await call("GET", "/orders/ord-none", shop);
    for (const id of [theirs, desk]) {
      const res = await call("GET", `/orders/${id}`, shop);
      expect([res.statusCode, res.body]).toEqual([missing.statusCode, missing.body]);
    }
  });

  it("does not trust a cached view that an older replica wrote without the placer", async () => {
    const { order, call, system } = await setup({ cache: Object.assign(new NoCache(), { orderView: async (_id: string, load: () => Promise<object | null>) => ({ ...(await load()), placedBy: undefined }) }) });
    const shop = await token("service-account-demo-shop", ["shop"]);
    const { orderId } = (await order(shop, "s-1")).json();
    expect((await call("GET", `/orders/${orderId}`, shop)).json().placedBy).toBe("demo-shop");
    await system.close();
  });

  it("takes the reviewer from the sign-in, ignores a typed name, and lets nobody decide about their own order", async () => {
    const { order, call, system } = await setup();
    const both = await token("olga", ["order-desk", "reviewer"]);
    const rita = await token("rita", ["reviewer"]);
    await order(both, "f-1", { paymentToken: "tok_suspected_fraud" });
    await system.drain();
    const [forOlga] = (await call("GET", "/reviews", both)).json().reviews;
    const [forRita] = (await call("GET", "/reviews", rita)).json().reviews;
    expect([forOlga.placedByYou, forRita.placedByYou]).toEqual([true, false]);

    const url = `/reviews/${forRita.id}/resolve`;
    const own = await call("POST", url, both, { action: "cancel_and_refund", reviewer: "rita" });
    expect(own.statusCode).toBe(403);
    expect(own.json().error).toMatch(/you placed this order/);
    expect((await call("POST", "/reviews/rev-none/resolve", rita, { action: "cancel_and_refund" })).statusCode).toBe(404);
    expect((await call("POST", url, rita, {})).statusCode).toBe(400);

    const done = await call("POST", url, rita, { action: "cancel_and_refund", reviewer: "somebody else", note: "card flagged" });
    expect(done.json()).toMatchObject({ status: "resolved", reviewer: "rita" });
    expect(system.db.prepare("SELECT reviewer, reviewer_id FROM agent_reviews").get()).toEqual({ reviewer: "rita", reviewer_id: "id-rita" });
    const resolved = system.db.prepare("SELECT payload FROM outbox WHERE type = 'ReviewResolved'").get()!;
    expect(JSON.parse(String(resolved.payload)).reviewer).toBe("rita");
  });

  it("keeps who replayed a dead letter", async () => {
    const { order, call, system } = await setup({ broker: { maxAttempts: 1 } });
    await order(await token("olga", ["order-desk"]), "d-1", { shippingAddress: { ...ADDRESS, postalCode: "00000" } });
    const restore = failing(system, "payments", "VoidPayment");
    await system.drain();
    restore();
    const oscar = await token("oscar", ["operator"]);
    const [letter] = (await call("GET", "/dead-letters", oscar)).json().deadLetters;
    expect(letter.replayedBy).toBeNull();
    expect((await call("POST", `/dead-letters/${letter.id}/replay`, oscar)).statusCode).toBe(200);
    expect((await call("GET", "/dead-letters", oscar)).json().deadLetters[0]).toMatchObject({ id: letter.id, replayedBy: "oscar" });
  });

  it("puts the account into the trace", async () => {
    const { call, exporter } = await setup();
    await call("GET", "/orders", await token("vera", ["viewer"]));
    expect(exporter.getFinishedSpans().find((s) => s.name === "GET /orders")!.attributes["enduser.id"]).toBe("id-vera");
  });

  it("adds the new columns to a SQLite file from before", async () => {
    const dir = mkdtempSync(join(tmpdir(), "orders-"));
    const path = join(dir, "orders.db");
    openDb(path).close();
    const old = new DatabaseSync(path);
    old.exec("ALTER TABLE orders DROP COLUMN placed_by; ALTER TABLE orders DROP COLUMN placed_by_name; ALTER TABLE dead_letters DROP COLUMN replayed_by;");
    old.exec("INSERT INTO orders VALUES ('ord-old', 'c', 'completed', 1, 't', '{}', NULL, NULL, 1, 1)");
    old.close();
    const store = SqliteStore.open(path);
    expect((await store.orders.get("ord-old"))!.placedBy).toBeNull();
    expect(await store.orders.placedBy("id-olga", ["ord-old"])).toEqual(new Set());
    await store.close();
    rmSync(dir, { recursive: true });
  });
});

describe("without sign-in", () => {
  it("serves this computer only, says so, and needs a reviewer's name", async () => {
    const { system } = await makeSystem();
    app = buildServer(system);
    expect((await app.inject("/me")).json()).toEqual({ signIn: false, name: "local", fullName: "Local user", roles: ["viewer", "order-desk", "reviewer", "operator"] });
    expect((await app.inject("/reviews")).json()).toEqual({ reviews: [] });
    expect((await app.inject({ method: "POST", url: "/reviews/x/resolve", payload: { action: "proceed" } })).statusCode).toBe(400);
  });

  const on = { OIDC_ISSUER_URI: ISSUER, OIDC_AUDIENCE: AUDIENCE };

  it("chooses the address to listen on, and reads the sign-in settings", () => {
    expect(loadSettings({})).toMatchObject({ host: "127.0.0.1" });
    expect(loadSettings({}).signIn).toBeUndefined();
    expect(loadSettings({ PROCESS_ROLE: "worker" }).host).toBe("0.0.0.0");
    expect(loadSettings(on)).toMatchObject({ host: "0.0.0.0", signIn: { issuer: ISSUER, audience: AUDIENCE, jwksUri: `${ISSUER}/protocol/openid-connect/certs` } });
    expect(loadSettings({ ...on, OIDC_JWKS_URI: jwksUri, HOST: "10.0.0.1" })).toMatchObject({ host: "10.0.0.1", signIn: { jwksUri } });
    expect(loadSettings({ ...on, OIDC_ISSUER_URI: "http://localhost:8082/realms/order-saga" }).signIn).toBeDefined();
    for (const [change, message] of [
      [{ OIDC_AUDIENCE: "" }, /needs both/],
      [{ OIDC_ISSUER_URI: " " }, /needs both/],
      [{ OIDC_ISSUER_URI: "http://sign-in.example.test/realms/x" }, /must start with https/],
      [{ OIDC_ISSUER_URI: "sign-in" }, /must be an http or https address/],
      [{ OIDC_JWKS_URI: "file:///keys" }, /OIDC_JWKS_URI must be an http or https address/],
    ] as const) {
      expect(() => loadSettings({ ...on, ...change })).toThrow(message);
    }
  });

  it("refuses to start open on a real database or for other computers", () => {
    const check = (env: Record<string, string>) => () => checkOpenDoors(loadSettings(env));
    const database = { DATABASE_URL: "postgresql://u:p@db:5432/orders" };
    expect(check(database)).toThrow(/sign-in must be on/);
    expect(check({ HOST: "0.0.0.0" })).toThrow(/this computer only/);
    expect(check({})).not.toThrow();
    expect(check({ HOST: "localhost" })).not.toThrow();
    expect(check({ ...database, ...on })).not.toThrow();
    expect(check({ ...database, PROCESS_ROLE: "worker" })).not.toThrow();
  });
});
