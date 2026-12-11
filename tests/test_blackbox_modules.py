"""FIX-241 #2: every blackbox module a target asks for exists, and the regexp of the
module chosen for each static HTTP target matches that endpoint's real body."""
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
BLACKBOX = ROOT / "deploy/vm1-monitoring/blackbox/blackbox.yml"
PROMETHEUS = ROOT / "deploy/vm1-monitoring/prometheus/prometheus.yml"

# Body each static HTTP target answers with when healthy.
SAMPLE_BODIES = {
    "http://grafana:3000/api/health": '{"database":"ok","version":"12.3.0","commit":"x"}',
}


def blackbox_modules() -> dict:
    """module name -> list of fail_if_body_not_matches_regexp patterns."""
    text = BLACKBOX.read_text(encoding="utf-8")
    modules = {}
    for match in re.finditer(r"(?ms)^  ([A-Za-z0-9_]+):\n(.*?)(?=^  [A-Za-z0-9_]+:\n|\Z)", text):
        block = match.group(2)
        regexps = []
        body = re.search(r"(?ms)fail_if_body_not_matches_regexp:\n((?:\s+- .*\n?)+)", block)
        if body:
            regexps = [re.sub(r"^'(.*)'$", r"\1", line.strip()[2:].strip())
                       for line in body.group(1).splitlines() if line.strip().startswith("- ")]
        modules[match.group(1)] = regexps
    return modules


def jobs() -> dict:
    text = PROMETHEUS.read_text(encoding="utf-8")
    return {m.group(1): m.group(2) for m in re.finditer(
        r"(?ms)^  - job_name: ([A-Za-z0-9_-]+)\n(.*?)(?=^  - job_name: |\Z)", text)}


def default_module(block: str):
    m = re.search(r"params:\n\s+module:\n\s+- ([A-Za-z0-9_]+)", block)
    return m.group(1) if m else None


def static_targets(block: str):
    """(target, labels) of every static_configs entry."""
    out = []
    for m in re.finditer(r"(?ms)- targets: \[(.*?)\]\n\s+labels:\n((?:\s{10,}\S.*\n)+)", block):
        labels = dict(re.findall(r"^\s+([A-Za-z_]+):\s*(\S+)\s*$", m.group(2), re.M))
        for target in re.findall(r'"([^"]+)"', m.group(1)):
            out.append((target, labels))
    return out


# L10b: healthy body of each rendered HTTP probe, chosen by URL path.
PATH_BODIES = [
    (r"/healthz$", "ok"),
    (r"/metrics$", "# HELP x\n# TYPE x gauge\nx 1"),
    (r"^/[a-z-]+/readyz$", '{"status":"ready"}'),
    (r"^/[a-z-]+/livez$", '{"status":"alive"}'),
    (r"/api/health$", SAMPLE_BODIES["http://grafana:3000/api/health"]),
]


def body_for(url: str):
    path = re.sub(r"^[a-z]+://[^/]+", "", url)
    for pattern, body in PATH_BODIES:
        if re.search(pattern, path):
            return body
    return None


def rendered_groups() -> list:
    """(target, labels) of every file_sd group rendered from inventory.example.yml."""
    inventory = (ROOT / "deploy/inventories/inventory.example.yml").read_text(encoding="utf-8")
    with tempfile.TemporaryDirectory() as tmp:
        inv = Path(tmp) / "inventory.yml"
        inv.write_text(inventory.replace("CHANGE_ME", "192.0.2.10"), encoding="utf-8")
        subprocess.run([sys.executable, str(ROOT / "src/tools/render_targets.py"), "--inventory-file", str(inv),
                        "--output-dir", str(Path(tmp) / "targets"), "--dag-output", str(Path(tmp) / "dag.json")],
                       check=True, capture_output=True)
        out = []
        for path in (Path(tmp) / "targets").glob("*.json"):
            for group in json.loads(path.read_text(encoding="utf-8")):
                for target in group.get("targets", []):
                    out.append((path.name, target, group.get("labels", {})))
        return out


def rendered_modules() -> set:
    return {labels["module"] for _, _, labels in rendered_groups() if "module" in labels}


class BlackboxModuleTests(unittest.TestCase):
    def test_every_requested_module_exists(self):
        modules = set(blackbox_modules())
        wanted = set()
        for block in jobs().values():
            if default_module(block):
                wanted.add(default_module(block))
            wanted.update(labels["module"] for _, labels in static_targets(block) if "module" in labels)
        wanted |= rendered_modules()
        self.assertTrue(wanted)
        self.assertEqual(sorted(wanted - modules), [])

    def test_static_http_target_body_matches_its_module(self):
        modules = blackbox_modules()
        block = jobs()["http"]
        targets = static_targets(block)
        self.assertTrue(targets)
        for target, labels in targets:
            with self.subTest(target=target):
                self.assertIn(target, SAMPLE_BODIES, "add the healthy body of this endpoint to SAMPLE_BODIES")
                module = labels.get("module", default_module(block))
                patterns = modules[module]
                self.assertTrue(patterns, f"module {module} checks no body")
                for pattern in patterns:
                    self.assertRegex(SAMPLE_BODIES[target], pattern, f"module {module}")

    def test_rendered_http_target_body_matches_its_module(self):
        modules = blackbox_modules()
        targets = [(t, lb) for name, t, lb in rendered_groups() if name == "http.json"]
        self.assertTrue(targets)
        for target, labels in targets:
            with self.subTest(target=target):
                body = body_for(target)
                self.assertIsNotNone(body, "add a sample body for this path to PATH_BODIES")
                patterns = modules[labels["module"]]
                self.assertTrue(patterns, f"module {labels['module']} checks no body")
                for pattern in patterns:
                    self.assertRegex(body, pattern, f"module {labels['module']}")


if __name__ == "__main__":
    unittest.main()
