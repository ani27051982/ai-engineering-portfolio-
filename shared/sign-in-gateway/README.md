# Sign-in gateway

One way in for the projects that have people in front of them. It signs people in with Keycloak, keeps their tokens on the server, limits how much each caller may ask, and passes every request on with a signed token. The projects behind it check that token and the role again.

![Java 21](https://img.shields.io/badge/Java-21-ED8B00?logo=openjdk&logoColor=white)
![Spring Boot 4.2](https://img.shields.io/badge/Spring%20Boot-4.2-6DB33F?logo=springboot&logoColor=white)
![Spring Cloud Gateway](https://img.shields.io/badge/Spring%20Cloud%20Gateway-5-6DB33F?logo=spring&logoColor=white)
![Keycloak 26.8](https://img.shields.io/badge/Keycloak-26.8-4D4D4D?logo=keycloak&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-sessions-DC382D?logo=redis&logoColor=white)

## What it does

- **Tokens never reach the browser.** The browser gets a cookie that scripts can't read. The tokens stay in Redis, encrypted. This follows [RFC 10017](https://www.rfc-editor.org/rfc/rfc10017.html), the current advice for browser apps with sensitive data.
- **Two ways in.** People have a session. Other systems send their own access token with each request and have no session. A person's token doesn't work from outside, so a copy of one is worthless here.
- **One renewal at a time.** A page often sends many requests together, and a refresh token works once. Exactly one request renews, also with several gateway replicas.
- **Limits and a circuit breaker.** People, systems and file uploads each have limits, a breaker and a bulkhead of their own, so a busy system can't keep people from working. Only reads are repeated.
- **It fails shut.** Without Redis or Keycloak nobody gets in who isn't in already, and nobody is signed out because of it.

![Inside the gateway: first filters, a chain for browsers and one for systems, the session classes, limits and breaker, then the project, the screens, Redis and Keycloak. The color key is in the picture](docs/gateway-inside.png)

## Signing in

![Sign-in flow in 23 numbered steps: signing in, doing something such as a refund, and signing out. The color key is in the picture](docs/sign-in-flow.png)

| Address | What it does |
|---|---|
| `GET /auth/sign-in?returnTo=/orders` | Goes to Keycloak and comes back to that page. Only paths on this site are accepted |
| `POST /auth/sign-out` | Ends the session here and in Keycloak. Needs the anti-forgery header |
| `GET /auth/sign-out` | The same with a button, for screens without a script of their own, such as Streamlit |
| `GET /auth/healthz` | Says "ok" to a load balancer, without a session |
| `/api/**` | The project's API, without the `/api`. Only the routes in `API_PATHS` exist |
| everything else | The project's screens |

For a change, a page sends back the value of the cookie `XSRF-TOKEN` in the header `X-XSRF-TOKEN`. Angular does this by itself.

### When something is down

| What fails | What happens |
|---|---|
| Keycloak | Whoever is signed in goes on until their token ends, 5 minutes at most, and then reads that sign-in isn't available. The session stays. The sign-in page says the same |
| Redis | 503 with `Retry-After` for people, and nobody is signed out. Systems go on, uncounted |
| The project's API | The breaker opens when half of the last 20 calls failed, and rests for 10 seconds. A failed change is answered with the advice to send it again with the same `Idempotency-Key` |
| One gateway replica | Another one takes over, because the sessions are in Redis |
| An account is switched off | Its access ends with the next renewal, within 5 minutes |

## Adding a project

1. Describe its roles, test people and systems in `<project>/sign-in/sign-in.json`. [The one of the tests](src/test/resources/realm/sign-in.json) is a small example.
2. Write its two Keycloak realms: `python3 shared/sign-in-gateway/keycloak/make_realm.py <project>/sign-in/sign-in.json`.
   - `realm-local.json` has test people with a shared password, for your own computer.
   - `realm-cloud.json` has no people and no secrets. Roles marked `secondStep` need a passkey, or a password and a code.
3. Put the gateway in front, in the project's `docker-compose.yml` and in its `k8s/base` (`shared/sign-in-gateway/k8s/gateway`).
4. Check the token and the role in the project's API, and write down who did what.

### Settings

| Variable | Meaning | Default |
|---|---|---|
| `PUBLIC_URL` | Where browsers reach the gateway. Must be https, except on your own computer | `http://localhost:8080` |
| `OIDC_ISSUER_URI` | The realm, as browsers and tokens name it | |
| `OIDC_INTERNAL_ISSUER_URI` | The same realm, as the gateway reaches it | the issuer |
| `OIDC_AUDIENCE` | The API that the tokens are for | `api` |
| `OIDC_CLIENT_ASSERTION_FILE` | The Kubernetes token that proves who the gateway is | |
| `OIDC_CLIENT_SECRET` | In its place, on your own computer only | |
| `SESSION_KEYS` | Base64 keys of 32 bytes, with commas between them. The first one seals, all of them open, so you can change a key without signing everybody out. Make one with `openssl rand -base64 32` | |
| `REDIS_URL` | Sessions, tokens and counters | `redis://localhost:6379` |
| `REDIS_CA_CERT` | The certificate authority of a private Redis, as PEM text. Needs `SPRING_PROFILES_ACTIVE=redis-ca` | |
| `API_URL`, `SCREENS_URL` | What is behind the gateway | |
| `API_PATHS`, `UPLOAD_PATHS` | The routes that exist, and which of them take files | `/api/v1/**`, none |
| `SCREENS_NEED_SESSION` | `true` when the screens' server calls the API for the person, as Streamlit does | `false` |
| `TRUSTED_PROXIES` | How many of your own load balancers stand in front | `0` |
| `LIMIT_PERSON_RATE`, `LIMIT_SYSTEM_RATE` | Requests a second for each person and each system | 20, 200 |

The rest is in [application.yml](src/main/resources/application.yml). The gateway doesn't start with settings that would leave a door open, such as http in public or the development key.

## In a cloud

![Deployment on Kubernetes: load balancer, Keycloak, gateway, project pods, data services and platform on AWS, Azure or Google Cloud. The color key is in the picture](docs/deployment.png)

- **Gateway:** `k8s/gateway` is a part of each project's own manifests. Its network rules let only the gateway reach the project's API and screens. They need a network plugin that enforces them: switch network policy on in the Amazon VPC CNI, and use Azure CNI with Cilium or GKE Dataplane V2.
- **Keycloak:** `k8s/keycloak` runs once for all projects, in the namespace `identity`, with overlays for AWS, Azure and Google Cloud. Apply the projects' realms first (`kubectl apply -k <project>/sign-in`), because Keycloak reads them when it starts for the first time. Later changes to a realm go through Keycloak's admin pages.
- **No stored passwords between services:** each gateway shows Keycloak its Kubernetes service account token, which Kubernetes renews every few minutes.
- **Admin pages:** they have no public address. Use `kubectl -n identity port-forward svc/keycloak 8081:80`.

## Tests

```bash
mvn verify                                             # needs Docker, for Redis and Keycloak
cd keycloak && python3 -m unittest test_make_realm.py  # the realm files
```

54 tests cover 99.6% of the lines and every branch. They run the gateway with a real Redis and with a Keycloak that can be told to fail, and once more with a real Keycloak 26.8.4 and both realm files: sign-in, renewal, sign-out, the second step with a code, and the signed proofs of the gateway and of another system.

Tried here, by hand: the Keycloak image with a read-only file system and PostgreSQL, a gateway that proved itself with a service account token from a real Kubernetes 1.35 API server, and the manifests against that server. Not tried: a real AWS, Azure or Google Cloud.

Author: Animesh Kumar Dubey
