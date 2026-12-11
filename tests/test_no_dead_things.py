"""Nothing in the repo is dead (RULES L5, CLEAN-2).

1. Allow-list: every compose service of the three machines, every Prometheus job, every DAG
   node of the reference inventory and every ``service`` label written in a rule must be
   listed in docs/COMPONENTS.md (the source of truth).
2. Every ``.py`` / ``.sh`` under ``src/`` and ``deploy/`` is started or imported by
   something that runs: compose, systemd, demo.sh, bootstrap.sh, CI or other code. Tests,
   docs and alert text do not count.
3. Every recording rule is read by a rule, a dashboard or a tool.
4. Every variable of ``.env.example`` is read by a compose file or a script.
"""

from __future__ import annotations

import re
import subprocess
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
COMPONENTS = ROOT / "docs" / "COMPONENTS.md"
COMPOSE_FILES = (
    "deploy/vm1-monitoring/compose.yaml",
    "deploy/vm2-workload/compose.yaml",
    "deploy/ec2-cloud/compose.yaml",
)
PROMETHEUS = ROOT / "deploy/vm1-monitoring/prometheus/prometheus.yml"
RULES_DIR = ROOT / "deploy/vm1-monitoring/prometheus/rules"
INVENTORY = ROOT / "deploy/inventories/inventory.example.yml"


def compose_services(path: Path) -> set[str]:
    names: set[str] = set()
    in_services = False
    for line in path.read_text(encoding="utf-8").splitlines():
        if re.match(r"^\S", line):
            in_services = line.startswith("services:")
            continue
        m = re.match(r"^  ([A-Za-z0-9_.-]+):\s*$", line)
        if in_services and m:
            names.add(m.group(1))
    return names


def prometheus_jobs() -> set[str]:
    text = PROMETHEUS.read_text(encoding="utf-8")
    return set(re.findall(r"^\s*-\s*job_name:\s*[\"']?([A-Za-z0-9_.-]+)", text, re.M))


def topology_nodes() -> set[str]:
    text = INVENTORY.read_text(encoding="utf-8")
    topo = text[text.index("\ntopology:"):]
    return set(re.findall(r"^\s+- id:\s*[\"']?([A-Za-z0-9_.-]+)", topo, re.M))


def rule_service_labels() -> set[str]:
    """Literal ``service: x`` labels and ``service="x"`` selectors; templated values are skipped."""
    found: set[str] = set()
    for path in sorted(RULES_DIR.glob("*.yml")):
        for line in path.read_text(encoding="utf-8").splitlines():
            if line.lstrip().startswith("#"):
                continue
            for value in re.findall(r"^\s*service:\s*[\"']?([^\"'\s#]+)", line):
                found.add(value)
            for value in re.findall(r"service=~?\"([^\"]+)\"", line):
                found.update(v for v in value.split("|") if v)
    return {v for v in found if "{{" not in v and "$" not in v}


def listed_components() -> set[str]:
    """Backticked names in the first column of every table row of COMPONENTS.md."""
    names: set[str] = set()
    for line in COMPONENTS.read_text(encoding="utf-8").splitlines():
        if not line.startswith("|") or line.startswith("|---"):
            continue
        first = line.split("|")[1]
        names.update(re.findall(r"`([^`]+)`", first))
    return names


def tracked_files() -> list[str]:
    out = subprocess.run(["git", "ls-files", "-z"], cwd=ROOT, capture_output=True, check=True).stdout
    return [p for p in out.decode("utf-8").split("\0") if p and (ROOT / p).is_file()]


def is_test(path: str) -> bool:
    return path.startswith("tests/") or "/tests/" in path or Path(path).name.startswith("test_")


def read(path: str) -> str:
    try:
        return (ROOT / path).read_text(encoding="utf-8")
    except UnicodeDecodeError:
        return ""


def is_runner(path: str) -> bool:
    """Files whose references start or import code (not docs, tests or alert text)."""
    name = Path(path).name
    if is_test(path):
        return False
    if path.startswith(".github/workflows/") or name in ("demo.sh", "bootstrap.sh", "compose.yaml", "Dockerfile"):
        return True
    if path.startswith("deploy/") and Path(path).suffix in (".service", ".timer", ".conf"):
        return True
    return Path(path).suffix in (".py", ".sh")


def unreferenced_scripts() -> list[str]:
    files = tracked_files()
    runners = {f: read(f) for f in files if is_runner(f)}
    dead = []
    for f in files:
        p = Path(f)
        if not re.match(r"(src|deploy)/.*\.(py|sh)$", f) or is_test(f) or p.name == "__init__.py":
            continue
        stem = re.escape(p.stem)
        pattern = re.compile(
            r"(?<![\w-])" + re.escape(p.name) + r"\b"
            + r"|\b(?:import|from)\s+[\w.]*\b" + stem + r"\b"
            + r"|from\s+[\w.]+\s+import\s+[^\n]*\b" + stem + r"\b"
        )
        if not any(g != f and pattern.search(text) for g, text in runners.items()):
            dead.append(f)
    return dead


def unused_recording_rules() -> list[str]:
    readers = {f: read(f) for f in tracked_files()
               if not is_test(f) and (f.endswith((".yml", ".json", ".py")))}
    records: set[str] = set()
    for path in sorted(RULES_DIR.glob("*.yml")):
        records.update(re.findall(r"^\s*-?\s*record:\s*([\w:]+)", path.read_text(encoding="utf-8"), re.M))
    dead = []
    for record in sorted(records):
        use = re.compile(re.escape(record) + r"(?![\w:])")
        own = re.compile(r"record:\s*" + re.escape(record) + r"(?![\w:])")
        if not any(use.search(own.sub("", text)) for text in readers.values()):
            dead.append(record)
    assert records, "no recording rule found: the parser is broken"
    return dead


def unused_env_vars() -> list[str]:
    readers = {f: read(f) for f in tracked_files()
               if f != ".env.example" and not is_test(f) and not f.endswith(".md")}
    names = re.findall(r"^([A-Z][A-Z0-9_]*)=", read(".env.example"), re.M)
    return [n for n in names if not any(re.search(r"\b" + n + r"\b", t) for t in readers.values())]


class NoDeadCodeTests(unittest.TestCase):
    def test_every_script_is_started_or_imported(self):
        self.assertEqual(unreferenced_scripts(), [])

    def test_every_recording_rule_is_read(self):
        self.assertEqual(unused_recording_rules(), [])

    def test_every_env_example_variable_is_read(self):
        self.assertEqual(unused_env_vars(), [])


class ComponentsAllowListTests(unittest.TestCase):
    def setUp(self):
        self.assertTrue(COMPONENTS.is_file(), "docs/COMPONENTS.md is the allow-list (RULES L5)")
        self.listed = listed_components()

    def assert_listed(self, kind: str, names: set[str]):
        self.assertTrue(names, f"no {kind} found: the parser is broken")
        missing = sorted(names - self.listed)
        self.assertEqual(missing, [], f"{kind} missing from docs/COMPONENTS.md")

    def test_every_compose_service_is_listed(self):
        for rel in COMPOSE_FILES:
            with self.subTest(compose=rel):
                self.assert_listed(f"service of {rel}", compose_services(ROOT / rel))

    def test_every_prometheus_job_is_listed(self):
        self.assert_listed("job_name", prometheus_jobs())

    def test_every_topology_node_is_listed(self):
        self.assert_listed("topology node", topology_nodes())

    def test_every_rule_service_label_is_listed(self):
        self.assert_listed("rule service label", rule_service_labels())


if __name__ == "__main__":
    unittest.main()
