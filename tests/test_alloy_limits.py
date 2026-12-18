"""L8: Alloy memory limits sized from lab measurements (11/12 17:20)."""

from pathlib import Path
import re
import unittest

ROOT = Path(__file__).resolve().parents[1]
EXPECTED = {
    "deploy/vm1-monitoring/compose.yaml": "256m",  # used 99/128 MiB
    "deploy/vm2-workload/compose.yaml": "256m",    # used 92/128 MiB, fired ContainerHighMemory #55
    "deploy/ec2-cloud/compose.yaml": "192m",       # used 65/128 MiB, EC2 has ~430 MB usable
}


def alloy_mem_limit(compose: str) -> str:
    block = compose[compose.index("\n  alloy:\n"):]
    nxt = re.search(r"\n  [A-Za-z0-9_-]+:\n", block[1:])
    block = block[:nxt.start() + 1] if nxt else block
    return re.search(r"\n    mem_limit: (\S+)", block).group(1)


class AlloyLimitTests(unittest.TestCase):
    def test_l8_alloy_mem_limit_per_host(self):
        for path, limit in EXPECTED.items():
            with self.subTest(compose=path):
                self.assertEqual(alloy_mem_limit((ROOT / path).read_text(encoding="utf-8")), limit)

    def test_l8_container_high_memory_threshold_stays_70_percent(self):
        rules = (ROOT / "deploy/vm1-monitoring/prometheus/rules/resources.yml").read_text(encoding="utf-8")
        block = rules[rules.index("alert: ContainerHighMemory"):]
        self.assertRegex(block[:block.index("for:")], r"\)\s*> 70\n")


class ChaosLogTests(unittest.TestCase):
    """L21, lab 12/12 16:10: the log link on #95 (cpu-anomaly) opened an empty page. VM2 logs
    ~800 lines a day; the scenario wrote to a file Alloy does not read."""

    CONFIG = (ROOT / "deploy/common/alloy/config.alloy").read_text(encoding="utf-8")

    def test_alloy_reads_moni_chaos_from_journald_with_its_own_service_label(self):
        block = self.CONFIG[self.CONFIG.index('loki.source.journal "chaos"'):]
        block = block[:block.index("}\n") + 2]
        self.assertIn('matches    = "SYSLOG_IDENTIFIER=moni-chaos"', block)
        self.assertIn('service = "moni-chaos"', block)
        self.assertIn('host = sys.env("MONI_HOST")', block)

    def test_unit_matches_stay_alone(self):
        # journald ANDs matches on different fields: mixing them would empty the EC2 source.
        block = self.CONFIG[self.CONFIG.index('loki.source.journal "units"'):]
        line = next(l for l in block.splitlines() if "matches" in l)
        self.assertNotIn("SYSLOG_IDENTIFIER", line)

    def test_l56_units_source_ships_ssh_logins(self):
        # SSH is the only remote shell into the three machines; its log-ins belong in Loki.
        block = self.CONFIG[self.CONFIG.index('loki.source.journal "units"'):]
        line = next(l for l in block.splitlines() if "matches" in l)
        for unit in ("deadman.service", "caddy.service", "ssh.service"):
            self.assertIn(f"_SYSTEMD_UNIT={unit}", line)

    def test_l56_units_source_labels_each_line_with_its_service(self):
        # Dashboard 07 filters on service=~"$service"; without the label caddy/deadman/ssh
        # lines only showed in the catch-all journald panel.
        block = self.CONFIG[self.CONFIG.index('loki.source.journal "units"'):]
        block = block[:block.index("\n}\n") + 3]
        self.assertRegex(block, r"relabel_rules\s*=\s*loki\.relabel\.journal_units\.rules")
        relabel = self.CONFIG[self.CONFIG.index('loki.relabel "journal_units"'):]
        relabel = relabel[:relabel.index("\n}\n") + 3]
        self.assertRegex(relabel, r'source_labels\s*=\s*\["__journal__systemd_unit"\]')
        self.assertRegex(relabel, r'target_label\s*=\s*"service"')

    def test_cpu_load_also_logs_to_journald(self):
        script = (ROOT / "deploy/vm2-workload/chaos/cpu-load.sh").read_text(encoding="utf-8")
        self.assertIn("systemd-cat -t moni-chaos", script)

    def test_vm2_alloy_mounts_the_journal(self):
        compose = (ROOT / "deploy/vm2-workload/compose.yaml").read_text(encoding="utf-8")
        self.assertIn("/var/log/journal:/var/log/journal:ro", compose)



class AlloyScrapeTests(unittest.TestCase):
    """L58: Prometheus scrapes Alloy on every machine, over Tailscale only."""

    def test_vm2_and_ec2_alloy_publish_metrics_on_the_tailscale_ip(self):
        for path, bind in (("deploy/vm2-workload/compose.yaml", "${WORKLOAD_APP_BIND_IP"),
                           ("deploy/ec2-cloud/compose.yaml", "${CLOUD_TAILSCALE_IP")):
            compose = (ROOT / path).read_text(encoding="utf-8")
            block = compose[compose.index("\n  alloy:\n"):]
            nxt = re.search(r"\n  [A-Za-z0-9_-]+:\n", block[1:])
            block = block[:nxt.start() + 1] if nxt else block
            with self.subTest(compose=path):
                self.assertNotIn("127.0.0.1:12345", block)
                self.assertIn("--server.http.listen-addr=:12345", block)
                self.assertRegex(block, r'- "' + re.escape(bind) + r'[^"]*:\$\{[A-Z_]*ALLOY_PORT:-12345\}:12345"')

    def test_prometheus_alloy_job_reads_the_rendered_targets(self):
        prom = (ROOT / "deploy/vm1-monitoring/prometheus/prometheus.yml").read_text(encoding="utf-8")
        job = prom[prom.index("  - job_name: alloy"):]
        job = job[:job.index("  - job_name:", 5)]
        self.assertIn("/etc/prometheus/targets/alloy.json", job)

    def test_example_inventory_ships_alloy_on_both_remote_hosts(self):
        inv = (ROOT / "deploy/inventories/inventory.example.yml").read_text(encoding="utf-8")
        self.assertEqual(len(re.findall(r"profiles: \[[^\]]*\balloy\b", inv)), 2)


class UplinkProbeTests(unittest.TestCase):
    """L62: Prometheus pings two public resolvers from VM1 (job uplink, node vm1-uplink)."""

    def test_prometheus_has_an_uplink_icmp_job_on_vm1_uplink(self):
        prom = (ROOT / "deploy/vm1-monitoring/prometheus/prometheus.yml").read_text(encoding="utf-8")
        job = prom[prom.index("  - job_name: uplink"):]
        job = job[:job.index("  - job_name:", 5)]
        self.assertIn("icmp_host", job)
        self.assertIn("node: vm1-uplink", job)
        self.assertIn("host: monitoring-vm1", job)
        self.assertGreaterEqual(len(re.findall(r"- \d+\.\d+\.\d+\.\d+\n", job)), 2)

    def test_probe_scrape_failed_covers_the_uplink_job(self):
        rules = (ROOT / "deploy/vm1-monitoring/prometheus/rules/observability.yml").read_text(encoding="utf-8")
        self.assertIn('up{job=~"http|icmp|vpn-tunnel|uplink"} == 0', rules)

if __name__ == "__main__":
    unittest.main()
