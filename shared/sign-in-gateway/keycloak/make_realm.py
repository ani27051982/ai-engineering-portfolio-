# Author: Animesh Kumar Dubey
"""Writes the two Keycloak realms of a project from one short description of its roles, test people and systems.

    python3 make_realm.py path/to/sign-in.json            # writes realm-local.json and realm-cloud.json beside it
    python3 make_realm.py path/to/sign-in.json --check    # fails when they are not up to date

realm-local.json is for one computer: test people, whose shared password everybody can read, and http.
realm-cloud.json has no people and no secrets. The gateway and the systems prove who they are with signed tokens, and
roles that move money or decide something need a second step. A system marked "localOnly", such as the robot that runs
a demo, is left out of it.

Keycloak fills in the ${...} values when it reads a file: TEST_PASSWORD and one secret per client for realm-local.json;
KUBERNETES_URL, the address of each project (such as ORDER_SAGA_URL) and one JWKS address per system for realm-cloud.json.
"""

import json
import sys
from pathlib import Path

SECOND_STEP = "second-step"
FLOW = "browser with second step"
GATEWAY = "gateway"
# Seconds: a token, half an hour without use, ten hours at the longest. The gateway has the same limits.
TOKEN, IDLE, LONGEST = 300, 1800, 36000


def mapper(name: str, kind: str, **config: str) -> dict:
    base = {"access.token.claim": "true", "id.token.claim": "false", "userinfo.token.claim": "false",
            "introspection.token.claim": "true"}
    return {"name": name, "protocol": "openid-connect", "protocolMapper": kind, "config": base | config}


def claims(project: dict, extra: dict | None = None) -> list[dict]:
    """The access token names the one API it is for and what the caller may do there, and nothing else."""
    fixed = [mapper(name, "oidc-hardcoded-claim-mapper", **{
        "claim.name": name, "claim.value": value, "jsonType.label": "String"}) for name, value in (extra or {}).items()]
    return [
        mapper("audience", "oidc-audience-mapper", **{"included.custom.audience": project["audience"]}),
        mapper("roles", "oidc-usermodel-realm-role-mapper", **{
            "claim.name": "roles", "jsonType.label": "String", "multivalued": "true"}),
        mapper("username", "oidc-usermodel-attribute-mapper", **{
            "user.attribute": "username", "claim.name": "preferred_username", "jsonType.label": "String"}),
        mapper("name", "oidc-full-name-mapper"),
        *fixed,
    ]


def client(project: dict, client_id: str, cloud: bool, **rest) -> dict:
    subject = f"system:serviceaccount:{project['namespace']}:{client_id}"
    proof = {"clientAuthenticatorType": "client-secret", "secret": f"${{{secret_name(client_id)}}}"}
    if cloud and client_id == GATEWAY:
        proof = {"clientAuthenticatorType": "federated-jwt"}
        rest["attributes"] = rest.get("attributes", {}) | {
            "jwt.credential.issuer": "kubernetes", "jwt.credential.sub": subject}
    elif cloud:
        # The system keeps its private key. Keycloak reads the public one from an address that belongs to the system.
        proof = {"clientAuthenticatorType": "client-jwt"}
        rest["attributes"] = rest.get("attributes", {}) | {
            "use.jwks.url": "true", "jwks.url": f"${{{env_name(client_id)}_JWKS_URL}}",
            "token.endpoint.auth.signing.alg": "PS256"}
    return {"clientId": client_id, "enabled": True, "publicClient": False, "standardFlowEnabled": False,
            "implicitFlowEnabled": False, "directAccessGrantsEnabled": False, "serviceAccountsEnabled": False,
            "fullScopeAllowed": False, "defaultClientScopes": ["basic"], "optionalClientScopes": [],
            "redirectUris": [], "webOrigins": []} | proof | rest


def env_name(client_id: str) -> str:
    return client_id.upper().replace("-", "_")


def secret_name(client_id: str) -> str:
    return env_name(client_id) + "_SECRET"


def service_account(system: dict) -> dict:
    return {"username": "service-account-" + system["clientId"], "enabled": True,
            "serviceAccountClientId": system["clientId"], "realmRoles": system["roles"]}


def person(project: dict, one: dict) -> dict:
    return {"username": one["username"], "enabled": True, "firstName": one["firstName"], "lastName": one["lastName"],
            "email": one["username"] + "@example.test", "emailVerified": True, "realmRoles": one["roles"],
            "credentials": [{"type": "password", "value": "${TEST_PASSWORD}", "temporary": False}]}


def step(authenticator: str, requirement: str, priority: int, config: str | None = None) -> dict:
    found = {"authenticator": authenticator, "authenticatorFlow": False, "requirement": requirement,
             "priority": priority, "userSetupAllowed": False}
    return found | ({"authenticatorConfig": config} if config else {})


def subflow(alias: str, requirement: str, priority: int) -> dict:
    return {"flowAlias": alias, "authenticatorFlow": True, "requirement": requirement, "priority": priority,
            "userSetupAllowed": False}


def flow(alias: str, description: str, top: bool, *steps: dict) -> dict:
    return {"alias": alias, "description": description, "providerId": "basic-flow", "topLevel": top,
            "builtIn": False, "authenticationExecutions": list(steps)}


def second_step_flow() -> dict:
    """A passkey is already two proofs in one. Whoever used a password and has an important role enters a code too."""
    forms, second = FLOW + ": forms", FLOW + ": code"
    return {
        "browserFlow": FLOW,
        "authenticationFlows": [
            flow(FLOW, "Password or passkey, and a code for important roles", True,
                 step("auth-cookie", "ALTERNATIVE", 10), subflow(forms, "ALTERNATIVE", 20)),
            flow(forms, "Name and password, or a passkey", False,
                 step("auth-username-password-form", "REQUIRED", 10), subflow(second, "CONDITIONAL", 20)),
            flow(second, "A code from an app, which a person sets up at their first sign-in", False,
                 step("conditional-user-role", "REQUIRED", 10, "has an important role"),
                 step("conditional-credential", "REQUIRED", 20, "did not use a passkey"),
                 step("auth-otp-form", "REQUIRED", 30)),
        ],
        "authenticatorConfig": [
            {"alias": "has an important role", "config": {"condUserRole": SECOND_STEP}},
            {"alias": "did not use a passkey", "config": {"credentials": "webauthn-passwordless", "included": "false"}},
        ],
    }


def realm(project: dict, cloud: bool) -> dict:
    roles = project["roles"]
    systems = [one for one in project.get("systems", []) if not (cloud and one.get("localOnly"))]
    public = f"${{{env_name(project['realm'])}_URL}}" if cloud else project["publicUrl"]
    people_roles = [name for name, role in roles.items() if not role.get("system")]
    made = {
        "realm": project["realm"],
        "displayName": project["displayName"] + ("" if cloud else " (development only)"),
        "enabled": True,
        "sslRequired": "all" if cloud else "external",
        "registrationAllowed": False,
        "resetPasswordAllowed": False,
        "editUsernameAllowed": False,
        "bruteForceProtected": True,
        "permanentLockout": False,
        "maxFailureWaitSeconds": 900,
        "failureFactor": 5,
        "accessTokenLifespan": TOKEN,
        "ssoSessionIdleTimeout": IDLE,
        "ssoSessionMaxLifespan": LONGEST,
        # Each refresh token works once. When an old one comes back, somebody copied it, and the session ends.
        "revokeRefreshToken": True,
        "refreshTokenMaxReuse": 0,
        "webAuthnPolicyPasswordlessPasskeysEnabled": True,
        "webAuthnPolicyPasswordlessRpEntityName": project["displayName"],
        "webAuthnPolicyPasswordlessUserVerificationRequirement": "required",
        "webAuthnPolicyPasswordlessResidentKey": "required",
        "eventsEnabled": True,
        "eventsExpiration": 7776000,
        "adminEventsEnabled": True,
        "roles": {"realm": [{"name": SECOND_STEP, "description": "Needs a passkey, or a password and a code"}] + [
            {"name": name, "description": role["description"]} | (
                {"composite": True, "composites": {"realm": [SECOND_STEP]}} if role.get("secondStep") else {})
            for name, role in roles.items()]},
        "scopeMappings": [{"client": GATEWAY, "roles": people_roles}] + [
            {"client": one["clientId"], "roles": one["roles"]} for one in systems],
        "clients": [
            client(project, GATEWAY, cloud, name="Sign-in gateway", standardFlowEnabled=True,
                   redirectUris=[public + "/auth/callback/keycloak"],
                   attributes={"pkce.code.challenge.method": "S256"}, protocolMappers=claims(project)),
            *[client(project, one["clientId"], cloud, name=one["name"], serviceAccountsEnabled=True,
                     protocolMappers=claims(project, one.get("claims"))) for one in systems],
        ],
        "users": [service_account(one) for one in systems]
                 + ([] if cloud else [person(project, one) for one in project["people"]]),
    }
    if cloud:
        made["passwordPolicy"] = "length(12) and notUsername(undefined) and passwordHistory(5)"
        made["identityProviders"] = [{
            "alias": "kubernetes", "providerId": "kubernetes", "enabled": True, "hideOnLogin": True,
            # Keycloak asks the cluster once, while it reads this file, who signs its tokens and where the keys are.
            "config": {"issuerDiscoveryUrl": "${KUBERNETES_URL}"}}]
        made |= second_step_flow()
    return made


def main(arguments: list[str]) -> int:
    source = Path(arguments[0])
    project = json.loads(source.read_text(encoding="utf-8"))
    late = []
    for name, cloud in (("realm-local.json", False), ("realm-cloud.json", True)):
        target = source.with_name(name)
        text = json.dumps(realm(project, cloud), indent=2, ensure_ascii=False) + "\n"
        if "--check" not in arguments:
            target.write_text(text, encoding="utf-8")
        elif not target.exists() or target.read_text(encoding="utf-8") != text:
            late.append(name)
    if late:
        print("Not up to date, run make_realm.py again:", ", ".join(late))
    return 1 if late else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
