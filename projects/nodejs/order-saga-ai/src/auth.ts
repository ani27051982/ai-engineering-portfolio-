// Who is calling, and may they? The token check, the roles and the one table that says who may use which route.
//
// Author: Animesh Kumar Dubey

import type { FastifyInstance } from "fastify";
import { createLocalJWKSet, createRemoteJWKSet, errors, jwtVerify, type JSONWebKeySet, type JWTPayload, type JWTVerifyGetKey } from "jose";
import type { SignInSettings } from "./config.js";

/** The roles in Keycloak (sign-in/sign-in.json). A shop is a system, never a person. */
export const ROLES = ["viewer", "order-desk", "reviewer", "operator", "shop"] as const;
export type Role = (typeof ROLES)[number];

const PEOPLE = ["viewer", "order-desk", "reviewer", "operator"] as const;

/**
 * Who may use which route, in one place. A route that is missing here stops the server at start, so
 * nobody can add an open one by mistake.
 *
 *   "anyone"     no sign-in: the probes, which the gateway does not pass on from outside
 *   "signed-in"  any valid token, whatever its roles
 */
export const PERMISSIONS: Readonly<Record<string, readonly Role[] | "anyone" | "signed-in">> = {
  "GET /health": "anyone",
  "GET /live": "anyone",
  "GET /me": "signed-in",
  "GET /status": PEOPLE,
  "GET /orders": [...PEOPLE, "shop"], // a shop gets its own orders only
  "GET /orders/:id": [...PEOPLE, "shop"], // the same: another one's order does not exist for it
  "POST /orders": ["order-desk", "shop"],
  "GET /catalog": PEOPLE,
  "GET /agent/decisions": PEOPLE,
  "GET /reviews": ["reviewer"],
  "POST /reviews/:id/resolve": ["reviewer"], // but not for an order they placed themselves
  "GET /dead-letters": ["operator"],
  "POST /dead-letters/:id/replay": ["operator"],
  "GET /messaging/stats": ["operator"],
};

export interface Actor {
  /** Keycloak's own id of the account: it stays the same when a name changes. */
  id: string;
  /** What is written down beside a decision: the user name, or the client id of a system. */
  name: string;
  fullName: string;
  roles: Role[];
}

/** Everybody, when sign-in is off: on your own computer without Docker. */
export const LOCAL_USER: Actor = { id: "local", name: "local", fullName: "Local user", roles: [...PEOPLE] };

export class Refused extends Error {
  constructor(
    readonly status: 401 | 503,
    message: string,
  ) {
    super(message);
  }
}

const SERVICE_ACCOUNT = "service-account-";
const text = (value: unknown): string => (typeof value === "string" ? value : "");

/** The person or system in a token that has already been checked. */
export function actorFrom(claims: JWTPayload): Actor {
  const username = text(claims.preferred_username);
  const name = username.startsWith(SERVICE_ACCOUNT) ? username.slice(SERVICE_ACCOUNT.length) : username;
  if (!claims.sub || !name) throw new Refused(401, "the token does not say who it is for");
  const granted: unknown[] = Array.isArray(claims.roles) ? claims.roles : [];
  return { id: claims.sub, name, fullName: text(claims.name) || name, roles: ROLES.filter((role) => granted.includes(role)) };
}

/** Whether Keycloak could not be asked, as opposed to an answer that the token is no good. */
const unreachable = (err: unknown) => !(err instanceof errors.JOSEError) || err instanceof errors.JWKSTimeout || err instanceof errors.JWKSInvalid || err.constructor === errors.JOSEError;

const KEYS_KEPT_MS = 10 * 60_000;
const KEYCLOAK_REST_MS = 10_000;

/**
 * Keycloak's public keys. They are read again every ten minutes, and when a token names a new one.
 * While Keycloak is away the last keys go on working, and it is asked again every ten seconds only.
 */
export function signingKeys(url: string, now: () => number = Date.now, keptMs = KEYS_KEPT_MS): JWTVerifyGetKey {
  const remote = createRemoteJWKSet(new URL(url), { timeoutDuration: 3000, cacheMaxAge: keptMs });
  let last: JSONWebKeySet | undefined;
  let restUntil = 0;
  return async (header, token) => {
    if (last && now() < restUntil) return createLocalJWKSet(last)(header, token);
    try {
      const key = await remote(header, token);
      last = remote.jwks();
      return key;
    } catch (err) {
      if (!unreachable(err)) throw err;
      restUntil = now() + KEYCLOAK_REST_MS;
      if (last) return createLocalJWKSet(last)(header, token);
      throw err;
    }
  };
}

export type Authenticate = (authorization: string | undefined) => Promise<Actor>;

/** Checks the signature, who issued the token, that it is for this API, and that it has not ended. */
export function tokenCheck(settings: SignInSettings, keys: JWTVerifyGetKey = signingKeys(settings.jwksUri)): Authenticate {
  return async (authorization) => {
    const token = /^bearer (\S+)$/i.exec(authorization ?? "")?.[1];
    if (!token) throw new Refused(401, "sign in first");
    try {
      const { payload } = await jwtVerify(token, keys, {
        issuer: settings.issuer,
        audience: settings.audience,
        algorithms: ["RS256", "PS256", "ES256"],
        requiredClaims: ["exp", "sub"],
        clockTolerance: 5,
      });
      return actorFrom(payload);
    } catch (err) {
      if (err instanceof Refused) throw err;
      if (unreachable(err)) throw new Refused(503, "sign-in is not available right now; try again shortly");
      throw new Refused(401, "the sign-in has ended or is not valid; sign in again");
    }
  };
}

declare module "fastify" {
  interface FastifyRequest {
    actor: Actor;
  }
}

const permissionFor = (method: string, url: string) => PERMISSIONS[`${method === "HEAD" ? "GET" : method} ${url}`];

/**
 * Puts the permission table in front of every route that is added afterwards. The check runs before
 * the body is read, so a stranger's request costs nothing. Without authenticate, sign-in is off.
 */
export function guard(app: FastifyInstance, authenticate: Authenticate | null): void {
  app.decorateRequest("actor");
  app.addHook("onRoute", (route) => {
    for (const method of [route.method].flat()) {
      if (!permissionFor(method, route.url)) throw new Error(`${method} ${route.url} has no entry in PERMISSIONS (src/auth.ts)`);
    }
  });
  app.addHook("onRequest", async (request, reply) => {
    request.actor = LOCAL_USER;
    const { url } = request.routeOptions;
    const allowed = url === undefined ? "anyone" : permissionFor(request.method, url)!;
    if (!authenticate || allowed === "anyone") return;
    try {
      request.actor = await authenticate(request.headers.authorization);
    } catch (err) {
      if (!(err instanceof Refused)) throw err;
      if (err.status === 401) reply.header("www-authenticate", "Bearer");
      else reply.header("retry-after", "10");
      return reply.code(err.status).send({ error: err.message });
    }
    request.otelSpan?.setAttribute("enduser.id", request.actor.id);
    if (allowed !== "signed-in" && !allowed.some((role) => request.actor.roles.includes(role))) {
      return reply.code(403).send({ error: `this needs one of these roles: ${allowed.join(", ")}` });
    }
  });
}

/** A shop is held to what it placed itself, unless the same account has a person's role too. */
export function onlyOwnOrders(actor: Actor): string | undefined {
  return actor.roles.some((role) => role !== "shop") ? undefined : actor.id;
}
