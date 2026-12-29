# Author: Animesh Kumar Dubey
"""The realm files are the lock on every project, so each promise they make has a test."""

import json
import shutil
import tempfile
import unittest
from pathlib import Path

import make_realm

SOURCE = Path(__file__).parent.parent / "src/test/resources/realm/sign-in.json"


class MakeRealm(unittest.TestCase):
    def setUp(self):
        self.folder = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.folder)
        self.source = self.folder / "sign-in.json"
        shutil.copy(SOURCE, self.source)

    def made(self) -> tuple[dict, dict]:
        self.assertEqual(make_realm.main([str(self.source)]), 0)
        return tuple(json.loads((self.folder / f"realm-{name}.json").read_text()) for name in ("local", "cloud"))

    def test_the_cloud_realm_has_no_people_and_no_secrets(self):
        local, cloud = self.made()
        self.assertEqual([user["username"] for user in cloud["users"]], ["service-account-demo-shop"])
        self.assertNotIn("secret", json.dumps(cloud).lower())
        self.assertEqual({one["clientAuthenticatorType"] for one in cloud["clients"]}, {"federated-jwt", "client-jwt"})
        self.assertEqual(cloud["sslRequired"], "all")
        self.assertEqual(len(local["users"]), 3)

    def test_a_system_for_one_computer_stays_out_of_the_cloud(self):
        project = json.loads(self.source.read_text())
        project["systems"].append({"clientId": "demo-robot", "name": "Robot", "roles": ["finance"], "localOnly": True})
        self.source.write_text(json.dumps(project))
        local, cloud = self.made()
        self.assertIn("service-account-demo-robot", [user["username"] for user in local["users"]])
        self.assertNotIn("demo-robot", json.dumps(cloud))

    def test_only_important_roles_need_the_second_step(self):
        for realm in self.made():
            composite = [role["name"] for role in realm["roles"]["realm"] if role.get("composite")]
            self.assertEqual(composite, ["finance"])
        self.assertEqual(self.made()[1]["browserFlow"], make_realm.FLOW)
        self.assertNotIn("browserFlow", self.made()[0])

    def test_nobody_gets_the_role_of_a_system(self):
        for realm in self.made():
            allowed = {one["client"]: one["roles"] for one in realm["scopeMappings"]}
            self.assertEqual(allowed, {"gateway": ["viewer", "finance"], "demo-shop": ["merchant"]})
            for client in realm["clients"]:
                self.assertFalse(client["fullScopeAllowed"] or client["publicClient"]
                                 or client["directAccessGrantsEnabled"] or client["implicitFlowEnabled"])

    def test_the_way_back_leads_to_the_gateway_alone(self):
        local, cloud = self.made()
        self.assertEqual(local["clients"][0]["redirectUris"], ["http://localhost:8080/auth/callback/keycloak"])
        self.assertEqual(cloud["clients"][0]["redirectUris"], ["${PROJECT_URL}/auth/callback/keycloak"])
        self.assertEqual(cloud["clients"][1]["redirectUris"], [])

    def test_check_finds_a_file_that_is_out_of_date(self):
        self.assertEqual(make_realm.main([str(self.source), "--check"]), 1)
        self.made()
        self.assertEqual(make_realm.main([str(self.source), "--check"]), 0)
        self.source.write_text(self.source.read_text().replace("Test project", "Another name"))
        self.assertEqual(make_realm.main([str(self.source), "--check"]), 1)


if __name__ == "__main__":
    unittest.main()
