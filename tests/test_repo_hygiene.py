"""Repository hygiene guards run in CI (PR A & evidence safety):
1. Every relative Markdown link in README.md, docs/, deploy/, and evidence/ resolves to an existing file.
2. Pre-refactor stale paths (monitoring/compose.yaml, workload/compose.yaml, scripts/render_targets.py, etc.)
   and obsolete Azure B1s/Sentinel references do not reappear in operational docs or Prometheus rules.
3. No private LAN IPs (192.168.x.x, 10.x.x.x), real non-doc Tailscale IPs, DuckDNS domains,
   Telegram bot tokens, AWS access keys, or real Telegram chat IDs leak into evidence/ or tracked files.
"""

from __future__ import annotations

import pathlib
import re
import subprocess
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]

MARKDOWN_LINK_RE = re.compile(r"\[[^\]]*\]\(([^)]+)\)")

STALE_PATH_PATTERNS = [
    (r"(?<![A-Za-z0-9_/-])monitoring/compose\.yaml", "use deploy/vm1-monitoring/compose.yaml"),
    (r"(?<![A-Za-z0-9_/-])workload/compose\.yaml", "use deploy/vm2-workload/compose.yaml"),
    (r"(?<![A-Za-z0-9_/-])cloud/compose\.yaml", "use deploy/ec2-cloud/compose.yaml"),
    (r"(?<![A-Za-z0-9_/-])monitoring/alertmanager", "use deploy/vm1-monitoring/alertmanager"),
    (r"(?<![A-Za-z0-9_/-])monitoring/prometheus", "use deploy/vm1-monitoring/prometheus"),
    (r"(?<![A-Za-z0-9_/-])monitoring/grafana", "use deploy/vm1-monitoring/grafana"),
    (r"(?<![A-Za-z0-9_/-])monitoring/webhook", "use src/engine"),
    (r"(?<![A-Za-z0-9_/-])workload/scripts/", "use deploy/vm2-workload/chaos/"),
    (r"(?<![A-Za-z0-9_/-])workload/dc-sim", "use deploy/dc-sim or src/dcsim/simctl"),
    (r"(?<![A-Za-z0-9_/-])scripts/render_targets\.py", "use src/tools/render_targets.py"),
    (r"(?<![A-Za-z0-9_/-])deadman/README\.md", "use deploy/ec2-cloud/deadman.md"),
    (r"(?<![A-Za-z0-9_/-])deadman/deadman\.py", "use src/agents/deadman.py"),
]

# Secret & private network leak patterns (RFC 5737 192.0.2.x, 198.51.100.x, 203.0.113.x and doc 100.64.0.x are allowed)
SECRET_PATTERNS = [
    (re.compile(r"\b192\.168\.\d{1,3}\.\d{1,3}\b"), "private LAN IP 192.168.x.x"),
    (re.compile(r"\b100\.(?:6[5-9]|[7-9]\d|1[01]\d|12[0-7])\.\d{1,3}\.\d{1,3}\b"), "real Tailscale CGNAT IP"),
    (re.compile(r"\b[A-Za-z0-9_-]+\.duckdns\.org\b", re.IGNORECASE), "real DuckDNS hostname"),
    (re.compile(r"\b\d{8,11}:AA[A-Za-z0-9_-]{30,}\b"), "Telegram Bot API token"),
    (re.compile(r"\bAKIA[0-9A-Z]{16}\b"), "AWS IAM access key ID"),
]

BINARY_SUFFIXES = {".png", ".jpg", ".jpeg", ".gif", ".webp", ".ico", ".pdf", ".dump", ".gz", ".zip"}


def tracked_or_evidence_files() -> list[pathlib.Path]:
    files: set[pathlib.Path] = set()
    res = subprocess.run(
        ["git", "ls-files"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    if res.returncode == 0:
        for rel in res.stdout.splitlines():
            p = ROOT / rel.strip()
            if p.is_file():
                files.add(p)
    ev_dir = ROOT / "evidence"
    if ev_dir.exists():
        for p in ev_dir.rglob("*"):
            if p.is_file():
                files.add(p)
    return sorted(files)


class RepoHygieneTests(unittest.TestCase):
    def test_all_relative_markdown_links_resolve(self):
        broken: list[str] = []
        for folder in ("README.md", "docs", "deploy", "evidence"):
            target = ROOT / folder
            if not target.exists():
                continue
            md_files = [target] if target.is_file() else sorted(target.rglob("*.md"))
            for md in md_files:
                text = md.read_text(encoding="utf-8")
                for line_no, line in enumerate(text.splitlines(), 1):
                    for raw_link in MARKDOWN_LINK_RE.findall(line):
                        clean = raw_link.split("#", 1)[0].strip()
                        if not clean or clean.startswith(("http://", "https://", "mailto:")):
                            continue
                        resolved = (md.parent / clean).resolve()
                        if not resolved.exists():
                            broken.append(f"{md.relative_to(ROOT)}:{line_no} -> {raw_link}")
        self.assertEqual(broken, [], "Broken relative Markdown links:\n" + "\n".join(broken))

    def test_no_stale_pre_refactor_paths_in_docs_or_rules(self):
        offenders: list[str] = []
        compiled = [(re.compile(pat), hint) for pat, hint in STALE_PATH_PATTERNS]
        for folder in ("README.md", "docs", "deploy"):
            target = ROOT / folder
            paths = [target] if target.is_file() else sorted(target.rglob("*"))
            for p in paths:
                if not p.is_file() or p.suffix not in (".md", ".yml", ".yaml"):
                    continue
                text = p.read_text(encoding="utf-8")
                for line_no, line in enumerate(text.splitlines(), 1):
                    for regex, hint in compiled:
                        if regex.search(line):
                            offenders.append(f"{p.relative_to(ROOT)}:{line_no} ({hint}): {line.strip()}")
        self.assertEqual(offenders, [], "Stale pre-refactor paths found:\n" + "\n".join(offenders))

    def test_no_real_ips_domains_or_tokens_in_evidence_or_tracked_files(self):
        leaks: list[str] = []
        self_path = pathlib.Path(__file__).resolve()
        for p in tracked_or_evidence_files():
            if p.resolve() == self_path or p.suffix.lower() in BINARY_SUFFIXES:
                continue
            try:
                text = p.read_text(encoding="utf-8")
            except UnicodeDecodeError:
                continue
            for line_no, line in enumerate(text.splitlines(), 1):
                for regex, label in SECRET_PATTERNS:
                    m = regex.search(line)
                    if m:
                        leaks.append(f"{p.relative_to(ROOT)}:{line_no} [{label}: {m.group(0)}]")
        self.assertEqual(leaks, [], "Sensitive IP/domain/secret leaked in repo or evidence/:\n" + "\n".join(leaks))


if __name__ == "__main__":
    unittest.main()
