# A stand-in for the Keycloak realm: it signs tokens with the same claims and serves its
# public keys, and it can be switched off.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import json
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Any

import jwt
from cryptography.hazmat.primitives.asymmetric import rsa
from jwt.algorithms import RSAAlgorithm

from ledger.config import SignIn

AUDIENCE = "payments-ledger-python-api"
ROLES = ("auditor", "payments-operator", "finance", "admin", "merchant")


class Realm:
    def __init__(self) -> None:
        self.away = False
        self.asked = 0
        self.change_key("first")
        realm = self

        class Keys(BaseHTTPRequestHandler):
            def do_GET(self) -> None:  # noqa: N802
                realm.asked += 1
                body = json.dumps({"keys": [realm.public_key]}).encode()
                self.send_response(503 if realm.away else 200)
                self.end_headers()
                self.wfile.write(b"" if realm.away else body)

            def log_message(self, *args: Any) -> None:
                pass

        self.server = HTTPServer(("127.0.0.1", 0), Keys)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.issuer = f"http://localhost:{self.server.server_port}/realms/test"
        self.sign_in = SignIn(self.issuer, AUDIENCE, f"{self.issuer}/protocol/openid-connect/certs")

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()

    def change_key(self, name: str) -> None:
        self.key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        self.key_id = name
        public = RSAAlgorithm.to_jwk(self.key.public_key(), as_dict=True)
        self.public_key = {**public, "kid": name, "alg": "RS256", "use": "sig"}

    def token(self, **claims: Any) -> str:
        """A valid token; a claim given as None is left out."""
        now = int(time.time())
        full = {"iss": self.issuer, "aud": AUDIENCE, "iat": now, "exp": now + 3600, "sub": "1", **claims}
        full = {name: value for name, value in full.items() if value is not None}
        return jwt.encode(full, self.key, algorithm="RS256", headers={"kid": self.key_id})

    def person(self, name: str, *roles: str) -> str:
        return self.token(sub=f"id-of-{name}", preferred_username=name, name=f"{name} Test", roles=list(roles))

    def merchant(self, merchant_id: str) -> str:
        return self.token(
            sub=f"id-of-{merchant_id}",
            preferred_username=f"service-account-{merchant_id}",
            roles=["merchant"],
            merchant_id=merchant_id,
        )


def bearer(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}
