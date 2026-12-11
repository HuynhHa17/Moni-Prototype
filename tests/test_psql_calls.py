"""FIX-PSQL: VM1 Postgres uses --auth-local=scram-sha-256, so every psql call into the
postgres container needs the password (from the container's own env) and must never prompt."""
from pathlib import Path
import re
import unittest

ROOT = Path(__file__).resolve().parents[1]
FILES = [ROOT / "demo.sh"] + sorted((ROOT / "src/tools").glob("*.py"))
SH_PSQL = 'PGPASSWORD="$POSTGRES_PASSWORD" exec psql -w'


class PsqlCallTests(unittest.TestCase):
    def test_no_bare_psql_into_the_postgres_container(self):
        for path in FILES:
            text = path.read_text(encoding="utf-8")
            with self.subTest(file=path.name):
                self.assertNotRegex(text, r"exec -T postgres\s*\\?\s*\n?\s*psql")
                self.assertNotRegex(text, r'"postgres",\s*"psql"')

    def test_every_psql_call_takes_the_password_from_the_container_and_never_prompts(self):
        for path in FILES:
            text = path.read_text(encoding="utf-8")
            calls = [line for line in text.splitlines() if re.search(r"\bexec psql\b", line)]
            mentions = re.search(r"exec -T|\"exec\", \"-T\"", text) and "psql" in text
            with self.subTest(file=path.name):
                if mentions:
                    self.assertTrue(calls, "psql into postgres must use the sh -c PGPASSWORD form")
                for line in calls:
                    self.assertIn(SH_PSQL, line)


if __name__ == "__main__":
    unittest.main()
