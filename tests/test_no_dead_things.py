"""L6 guards: nothing dead may stay in the repo (docs/RULES.md).

Tests that still fail on the current tree are marked expectedFailure, each with the
PR that removes the marker. The last PR of the CHỐT series must leave none.
"""
import importlib.util
import json
from pathlib import Path
import re
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
PROM = ROOT / "deploy/vm1-monitoring/prometheus"
COMPOSE_FILES = sorted(ROOT.glob("deploy/*/compose.yaml"))
DASHBOARDS = sorted((ROOT / "deploy/vm1-monitoring/grafana/dashboards").glob("*.json"))

_spec = importlib.util.spec_from_file_location("render_targets", ROOT / "src/tools/render_targets.py")
render = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(render)

JOB_REF = re.compile(r'job\s*(=~|=)\s*"([^"]*)"')


def prometheus_jobs() -> dict[str, str]:
    """job_name -> text of that scrape_config block."""
    text = (PROM / "prometheus.yml").read_text(encoding="utf-8")
    parts = re.split(r"^  - job_name:\s*", text, flags=re.M)[1:]
    jobs = {}
    for part in parts:
        name = part.split("\n", 1)[0].strip().strip("'\"")
        jobs[name] = part.split("\nrule_files:", 1)[0]
    return jobs


def job_names_in(text: str) -> set[str]:
    names = set()
    for op, value in JOB_REF.findall(text):
        names.update(v for v in value.split("|") if v) if op == "=~" else names.add(value)
    return names


def compose_services(path: Path) -> dict[str, str]:
    """service name -> text of its block, for the top-level services: map."""
    lines = path.read_text(encoding="utf-8").splitlines()
    services, current, inside = {}, None, False
    for line in lines:
        if re.match(r"^\S", line):
            inside = line.startswith("services:")
            current = None
            continue
        if not inside:
            continue
        m = re.match(r"^  ([A-Za-z0-9_.-]+):\s*$", line)
        if m:
            current = m.group(1)
            services[current] = ""
        elif current:
            services[current] += line + "\n"
    return services


class NoDeadThingsTests(unittest.TestCase):
    # Gỡ ở PR B: rule còn job=~"...|items-api" (phần D) và ec2-node-public (observability.yml).
    @unittest.expectedFailure
    def test_1_rule_jobs_exist_in_prometheus(self):
        jobs = set(prometheus_jobs())
        missing = {}
        for rule_file in sorted((PROM / "rules").glob("*.yml")):
            for name in job_names_in(rule_file.read_text(encoding="utf-8")) - jobs:
                missing.setdefault(name, []).append(rule_file.name)
        self.assertEqual(missing, {}, "rule dùng job không có trong prometheus.yml")

    @unittest.expectedFailure  # gỡ ở PR B (A: deadman, cloud-api; B: snmp, redfish không có gì sinh target)
    def test_2_file_sd_jobs_have_rendered_targets(self):
        example = (ROOT / "deploy/inventories/inventory.example.yml").read_text(encoding="utf-8")
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "inventory.yml"
            path.write_text(example.replace("CHANGE_ME", "192.0.2.10"), encoding="utf-8")
            inventory = render.read_inventory(path)
        rendered = set(render.build_targets_from_inventory(inventory))
        dead = []
        for name, block in prometheus_jobs().items():
            if "file_sd_configs" not in block:
                continue
            for pattern in re.findall(r"/etc/prometheus/targets/(\S+)", block):
                if not any(Path(f).match(pattern) for f in rendered):
                    dead.append(f"{name}: {pattern}")
        self.assertEqual(dead, [], "job file_sd không có file target nào được sinh ra")

    @unittest.expectedFailure  # gỡ ở PR A/B (cloudwatch-exporter, dc-sim)
    def test_3_compose_services_listed_in_components(self):
        components = (ROOT / "docs/COMPONENTS.md").read_text(encoding="utf-8")
        missing = [f"{path.parent.name}/{svc}" for path in COMPOSE_FILES
                   for svc in compose_services(path)
                   if not re.search(rf"(?<![\w-]){re.escape(svc)}(?![\w-])", components)]
        self.assertEqual(missing, [], "service compose không có trong docs/COMPONENTS.md")

    @unittest.expectedFailure  # gỡ ở PR B (phần D: dọn items-api/nginx)
    def test_4_no_old_architecture_names(self):
        allowed_files = {"docs/RULES.md", "tests/test_no_dead_things.py"}
        allowed_prefixes = ("docs/assets/",)
        files = subprocess.run(["git", "ls-files"], cwd=ROOT, capture_output=True, text=True,
                               check=True).stdout.splitlines()
        hits = []
        for rel in files:
            if rel in allowed_files or rel.startswith(allowed_prefixes):
                continue
            path = ROOT / rel
            try:
                text = path.read_text(encoding="utf-8")
            except (UnicodeDecodeError, OSError):
                continue
            for no, line in enumerate(text.splitlines(), 1):
                if not re.search(r"items-api|items_api|nginx", line, re.I):
                    continue
                if rel == "bootstrap.sh" and "old items-api/nginx architecture" in line:
                    continue
                if rel == "bootstrap.sh" and 'grep -Eq "items-api|nginx"' in line:
                    continue
                hits.append(f"{rel}:{no}")
        self.assertEqual(hits, [], "còn tên kiến trúc cũ")

    @unittest.expectedFailure  # gỡ ở PR B (cloud.json còn ec2-node-public)
    def test_5_dashboard_jobs_exist(self):
        jobs = set(prometheus_jobs())
        missing = {}
        for dash in DASHBOARDS:
            exprs = re.findall(r'"expr":\s*"((?:[^"\\]|\\.)*)"', dash.read_text(encoding="utf-8"))
            for expr in exprs:
                for name in job_names_in(json.loads(f'"{expr}"')) - jobs:
                    missing.setdefault(name, set()).add(dash.name)
        self.assertEqual(missing, {}, "dashboard dùng job không có thật")

    @unittest.expectedFailure  # gỡ ở PR F (logging + mem_limit cho mọi service)
    def test_6_compose_services_have_limits_and_logging(self):
        bad = [f"{path.parent.name}/{svc}" for path in COMPOSE_FILES
               for svc, block in compose_services(path).items()
               if "mem_limit:" not in block or "logging:" not in block]
        self.assertEqual(bad, [], "service thiếu mem_limit hoặc logging")


if __name__ == "__main__":
    unittest.main()
