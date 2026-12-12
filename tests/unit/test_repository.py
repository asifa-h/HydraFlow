import json
import re
import unittest
from pathlib import Path

from jsonschema import Draft202012Validator
from pglast import parse_sql

ROOT = Path(__file__).resolve().parents[2]


class RepositoryTests(unittest.TestCase):
    def test_canonical_schema_and_identity_contract(self):
        schema = json.loads((ROOT / "schemas/json/environment-v1.json").read_text(encoding="utf-8"))
        Draft202012Validator.check_schema(schema)
        self.assertEqual("1.0.0", schema["properties"]["schema_version"]["const"])
        self.assertTrue({"event_id", "event_time", "data_origin", "measurement", "metadata"} <= set(schema["required"]))
        self.assertEqual(set(schema["properties"]["data_origin"]["enum"]), {"observed","forecast","reanalysis","synthetic"})
        self.assertIn("original_unit", schema["properties"]["measurement"]["required"])

    def test_postgres_migration_syntax(self):
        for path in (ROOT / "infrastructure/postgres").glob("*.sql"):
            sql = "\n".join(line for line in path.read_text().splitlines() if not line.startswith(chr(92)))
            sql = re.sub(r":'(?:writer|reader|replay)_password'", "'test-placeholder'", sql)
            with self.subTest(path=path):
                parse_sql(sql.replace(chr(92) + 'gexec', ';'))

    def test_readme_local_links_resolve(self):
        doc = (ROOT / "README.md").read_text(encoding="utf-8")
        for link in re.findall(r"\]\(([^)]+)\)", doc):
            if "://" in link or link.startswith("#"):
                continue
            with self.subTest(link=link):
                self.assertTrue((ROOT / link.split("#")[0]).is_file())
