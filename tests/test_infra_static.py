"""Static checks of the Terraform and bundle text. Real validation runs only in CI."""
import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def read(rel):
    return (ROOT / rel).read_text(encoding="utf-8")


# Patterns for secret-like strings. Placeholder IDs of all zeros are allowed.
SECRET_PATTERNS = {
    "databricks token": re.compile(r"\bdapi[0-9a-f]{20,}\b"),
    "aws key": re.compile(r"\bAKIA[0-9A-Z]{16}\b"),
    "private key": re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----"),
    "storage key": re.compile(r"AccountKey=|SharedAccessSignature|[?&]sig=[A-Za-z0-9%]{20,}"),
    "secret assignment": re.compile(
        r"(?im)^\s*[\w.\"-]*(password|secret|token|api_key|access_key)[\w\"-]*\s*[=:]\s*"
        r"[\"']?(?!var\.|\$\{|[\"']?\s*$)[^\s\"'#]{6,}"),
    "real-looking guid": re.compile(
        r"\b(?!0{8}-0{4}-0{4}-0{4}-0{12})"
        r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b"),
}


def find_secrets(text):
    return [name for name, rx in SECRET_PATTERNS.items() if rx.search(text)]


def storage_default_is_deny(variables_tf, main_tf):
    var = re.search(r'variable\s+"storage_default_action"\s*{[^}]*?default\s*=\s*"(\w+)"',
                    variables_tf, re.S)
    wired = re.search(r"default_action\s*=\s*var\.storage_default_action", main_tf)
    return bool(var and var.group(1) == "Deny" and wired)


def shared_keys_off(main_tf):
    return bool(re.search(r"shared_access_key_enabled\s*=\s*false", main_tf))


def grant_schemas(tf_text):
    """Return the schema names that a databricks_grants block covers."""
    covered = set()
    blocks = re.finditer(r'resource\s+"databricks_grants"\s+"\w+"\s*{(.*?)\n}\n', tf_text, re.S)
    for m in blocks:
        body = m.group(1)
        if not re.search(r"^\s*schema\s*=", body, re.M):
            continue
        each = re.search(r"for_each\s*=\s*toset\(\[(.*?)\]\)", body, re.S)
        if each:
            covered |= set(re.findall(r'"(\w+)"', each.group(1)))
        covered |= set(re.findall(r'databricks_schema\.layer\["(\w+)"\]', body))
    return covered


def schema_names(tf_text):
    m = re.search(r"schemas\s*=\s*toset\(\[(.*?)\]\)", tf_text, re.S)
    return set(re.findall(r'"(\w+)"', m.group(1))) if m else set()


def job_paused(job_yml):
    return bool(re.search(r"^\s*pause_status:\s*PAUSED\b", job_yml, re.M))


def variable_block(variables_tf, name):
    m = re.search(r'variable\s+"%s"\s*{(.*?)\n}\n' % name, variables_tf, re.S)
    return m.group(1) if m else ""


def region_validation(variables_tf):
    """Return the regions in the location validation list, or an empty set."""
    m = re.search(r"validation\s*{.*?contains\(\s*\[(.*?)\]", variable_block(variables_tf, "location"), re.S)
    return set(re.findall(r'"(\w+)"', m.group(1))) if m else set()


def storage_name_rule(variables_tf):
    """Return the regex string from the storage_account_name validation, or None."""
    m = re.search(r'can\(regex\("([^"]+)"', variable_block(variables_tf, "storage_account_name"))
    return m.group(1) if m else None


def grant_targets(tf_text):
    """Return the grant block names that databricks_grants defines."""
    return set(re.findall(r'resource\s+"databricks_grants"\s+"(\w+)"', tf_text))


def output_names(outputs_tf):
    return set(re.findall(r'output\s+"(\w+)"', outputs_tf))


class InfraStaticTests(unittest.TestCase):
    def test_storage_default_action_is_deny(self):
        v, m = read("terraform/variables.tf"), read("terraform/main.tf")
        self.assertTrue(storage_default_is_deny(v, m))
        self.assertFalse(storage_default_is_deny(v.replace('"Deny"', '"Allow"'), m))
        # The example values file must not open the firewall.
        self.assertNotRegex(read("terraform/terraform.tfvars.example"),
                            r'storage_default_action\s*=\s*"Allow"')

    def test_shared_keys_are_off(self):
        m = read("terraform/main.tf")
        self.assertTrue(shared_keys_off(m))
        self.assertFalse(shared_keys_off(m.replace("= false", "= true")))

    def test_every_schema_has_a_grants_block(self):
        text = read("terraform/unity_catalog.tf")
        schemas = schema_names(text)
        self.assertEqual(schemas, {"bronze", "silver", "gold"})
        self.assertEqual(grant_schemas(text), schemas)
        # Remove the gold block: the check must notice.
        broken = text.replace('schema = databricks_schema.layer["gold"].id', "catalog = x")
        self.assertNotEqual(grant_schemas(broken), schemas)

    def test_bundle_job_is_paused(self):
        y = read("resources/orders_pipeline.yml")
        self.assertTrue(job_paused(y))
        self.assertFalse(job_paused(y.replace("PAUSED", "UNPAUSED")))

    def test_no_secret_like_strings_in_infra_files(self):
        files = sorted((ROOT / "terraform").glob("*.tf"))
        files += [ROOT / "databricks.yml", ROOT / "resources" / "orders_pipeline.yml",
                  ROOT / "terraform" / "terraform.tfvars.example"]
        files += sorted((ROOT / ".github" / "workflows").glob("*.yml"))
        self.assertGreaterEqual(len(files), 9)
        for f in files:
            self.assertEqual(find_secrets(f.read_text(encoding="utf-8")), [], f.name)

    def test_location_has_a_region_list_validation(self):
        v = read("terraform/variables.tf")
        regions = region_validation(v)
        self.assertIn(re.search(r'variable\s+"location".*?default\s*=\s*"(\w+)"', v, re.S).group(1), regions)
        self.assertGreaterEqual(len(regions), 5)
        self.assertEqual(region_validation(v.replace("validation", "check")), set())

    def test_storage_name_validation_accepts_3_to_24_lowercase(self):
        v = read("terraform/variables.tf")
        rule = storage_name_rule(v)
        self.assertEqual(rule, "^[a-z0-9]{3,24}$")
        for ok in ("abc", "a" * 24, "demolake01"):
            self.assertTrue(re.search(rule, ok), ok)
        for bad in ("ab", "a" * 25, "Demo", "demo-lake"):
            self.assertFalse(re.search(rule, bad), bad)
        # The default name (st + prefix + lake, prefix up to 12) must satisfy the same rule.
        self.assertTrue(re.search(rule, "st" + "p" * 12 + "lake"))
        self.assertRegex(read("terraform/main.tf"), r"var\.storage_account_name\s*!=")

    def test_each_grant_block_has_an_output(self):
        grants = grant_targets(read("terraform/unity_catalog.tf"))
        outs = output_names(read("terraform/outputs.tf"))
        self.assertEqual(grants, {"external_location", "catalog", "engineer_schemas", "gold", "landing"})
        expected = {"grant_target_external_location", "grant_target_catalog",
                    "grant_target_schemas", "grant_target_landing_volume"}
        self.assertLessEqual(expected, outs)
        self.assertNotIn("grant_target_catalog", output_names(read("terraform/outputs.tf").replace(
            'output "grant_target_catalog"', 'output "other"')))


    def test_secret_scanner_catches_planted_values(self):
        samples = {
            "databricks token": "token = " + "da" + "pi" + "0123456789abcdef" * 2,  # built from parts: not a real token
            "aws key": "key AKIAABCDEFGHIJKLMNOP",
            "private key": "-----BEGIN RSA PRIVATE KEY-----",
            "storage key": "DefaultEndpointsProtocol=https;AccountKey=abc",
            "secret assignment": 'client_secret = "hunter2hunter2"',
            "real-looking guid": "id = 3f2a9c1e-7b4d-4e8a-9c3b-1a2b3c4d5e6f",
        }
        for name, text in samples.items():
            self.assertIn(name, find_secrets(text), name)
        # Variable references and all-zero placeholder IDs are fine.
        self.assertEqual(find_secrets('client_secret = var.client_secret\n'
                                      'id = "00000000-0000-0000-0000-000000000000"'), [])


if __name__ == "__main__":
    unittest.main()
