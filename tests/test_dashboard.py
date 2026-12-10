import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import unittest
import uuid


ROOT = Path(__file__).resolve().parents[1]
DASHBOARD = ROOT / "deploy/vm1-monitoring/grafana/dashboards/host.json"


class HostDashboardTests(unittest.TestCase):
    def setUp(self):
        self.dashboard = json.loads(DASHBOARD.read_text(encoding="utf-8"))
        self.panels = {panel["id"]: panel for panel in self.dashboard["panels"]}
        self.content = [p for p in self.dashboard["panels"] if p["type"] != "row"]

    def test_http_result_requires_successful_http_scrape(self):
        expression = self.panels[1]["targets"][0]["expr"]
        self.assertIn('probe_success{job="http",host="$host"}', expression)
        self.assertIn('(up{job="http",host="$host"} == 1)', expression)
        self.assertIn("vector(-1)", expression)

    def test_missing_node_and_blackbox_data_use_unknown_fallback(self):
        node_expression = self.panels[2]["targets"][0]["expr"]
        blackbox_expression = self.panels[3]["targets"][0]["expr"]
        self.assertIn("vector(-1)", node_expression)
        self.assertIn("vector(-1)", blackbox_expression)

    def test_http_timeline_does_not_turn_missing_data_into_failure(self):
        expression = self.panels[8]["targets"][0]["expr"]
        self.assertIn('(up{job="http",host="$host"} == 1)', expression)
        self.assertIn("vector(-1)", expression)

    def test_status_maps_expose_unknown_failure_and_success(self):
        expected_mappings = {
            "-1": "CHƯA XÁC ĐỊNH",
            "0": "LỖI",
            "1": "ĐẠT",
        }
        defaults = self.panels[1]["fieldConfig"]["defaults"]
        mappings = defaults["mappings"][0]["options"]
        self.assertEqual(
            {key: mappings[key]["text"] for key in mappings},
            expected_mappings,
        )
        self.assertEqual(defaults["noValue"], "CHƯA XÁC ĐỊNH")

    def test_host_variable_includes_all_labeled_scrape_jobs(self):
        host_variable = self.dashboard["templating"]["list"][0]
        self.assertEqual(host_variable["definition"], "label_values(up, host)")
        self.assertEqual(host_variable["query"]["query"], "label_values(up, host)")

    def test_network_panel_uses_rate_in_bits_and_excludes_virtual_interfaces(self):
        panel = self.panels[9]
        self.assertEqual(panel["fieldConfig"]["defaults"]["unit"], "bps")
        expressions = [target["expr"] for target in panel["targets"]]
        self.assertEqual(len(expressions), 2)
        for metric, expression in zip(("receive", "transmit"), expressions):
            self.assertIn(f"node_network_{metric}_bytes_total", expression)
            self.assertIn("8 * rate(", expression)
            self.assertIn('device!~"lo|veth.*|docker.*|br-.*|virbr.*"', expression)
            self.assertIn('(up{job="node",host="$host"} == 1)', expression)

    def test_uptime_uses_boot_time_not_up(self):
        panel = self.panels[10]
        expression = panel["targets"][0]["expr"]
        self.assertTrue(expression.startswith("(time() - node_boot_time_seconds{"))
        self.assertIn('(up{job="node",host="$host"} == 1)', expression)
        self.assertEqual(panel["fieldConfig"]["defaults"]["noValue"], "CHƯA XÁC ĐỊNH")

    def test_container_panels_use_cadvisor_and_hide_lost_containers(self):
        cpu, ram, table = self.panels[11], self.panels[12], self.panels[13]
        self.assertIn("rate(container_cpu_usage_seconds_total{", cpu["targets"][0]["expr"])
        self.assertIn("container_memory_working_set_bytes{", ram["targets"][0]["expr"])
        self.assertEqual(ram["fieldConfig"]["defaults"]["unit"], "bytes")
        self.assertIn("container_last_seen", table["targets"][0]["expr"])
        self.assertIn("> time() - 60", table["targets"][0]["expr"])
        for panel in (cpu, ram, table):
            expression = panel["targets"][0]["expr"]
            self.assertIn('name!=""', expression)
            self.assertIn('(max(up{job="cadvisor",host="$host"}) == 1)', expression)
        self.assertFalse(cpu["fieldConfig"]["defaults"]["custom"]["spanNulls"])

    def test_disk_panel_excludes_ramfs_and_fuse_matching_rules(self):
        expression = self.panels[6]["targets"][0]["expr"]
        self.assertIn('ramfs|fuse.*', expression)


    def test_panels_do_not_overlap_and_fit_the_grid(self):
        cells = {}
        for panel in self.dashboard["panels"]:
            pos = panel["gridPos"]
            self.assertLessEqual(pos["x"] + pos["w"], 24, panel["title"])
            for x in range(pos["x"], pos["x"] + pos["w"]):
                for y in range(pos["y"], pos["y"] + pos["h"]):
                    self.assertNotIn((x, y), cells, f'{panel["title"]} chồng {cells.get((x, y))}')
                    cells[(x, y)] = panel["title"]

    def test_overview_row_answers_status_at_a_glance(self):
        top = sorted(
            (p for p in self.content if p["gridPos"]["y"] == 1),
            key=lambda p: p["gridPos"]["x"],
        )
        self.assertEqual(
            [p["title"] for p in top],
            ["HTTP /health", "Độ trễ HTTP", "CPU", "RAM", "Disk đầy nhất", "Uptime"],
        )

    def test_cpu_uses_same_window_and_threshold_as_rule(self):
        for pid in (4, 15):
            expression = self.panels[pid]["targets"][0]["expr"]
            self.assertIn("[2m]", expression)
            self.assertNotIn("[5m]", expression)
        steps = self.panels[4]["fieldConfig"]["defaults"]["thresholds"]["steps"]
        self.assertEqual(steps[-1]["value"], 85)
        disk_steps = self.panels[6]["fieldConfig"]["defaults"]["thresholds"]["steps"]
        self.assertEqual(disk_steps[-1]["value"], 90)

    def test_legends_do_not_show_instance_addresses(self):
        for panel in self.content:
            for target in panel.get("targets", []):
                self.assertNotIn("{{instance}}", target.get("legendFormat", ""), panel["title"])

    def test_alert_table_lists_prometheus_alerts_for_selected_host(self):
        panel = self.panels[18]
        self.assertEqual(panel["targets"][0]["expr"], 'ALERTS{host="$host"}')
        self.assertEqual(panel["fieldConfig"]["defaults"]["noValue"], "Không có cảnh báo")

    def test_collection_status_covers_every_scrape_job(self):
        jobs = {pid: self.panels[pid]["targets"][0]["expr"] for pid in (2, 3, 19)}
        self.assertIn('up{job="node",host="$host"}', jobs[2])
        self.assertIn('up{job="http",host="$host"}', jobs[3])
        self.assertIn('up{job="cadvisor",host="$host"}', jobs[19])
        for expression in jobs.values():
            self.assertIn("vector(-1)", expression)



class ServiceDashboardTests(unittest.TestCase):
    def setUp(self):
        path = ROOT / "deploy/vm1-monitoring/grafana/dashboards/service.json"
        self.dashboard = json.loads(path.read_text(encoding="utf-8"))
        self.panels = {panel["id"]: panel for panel in self.dashboard["panels"]}
        self.content = [p for p in self.dashboard["panels"] if p["type"] != "row"]

    def test_uid_and_host_and_role_variables(self):
        self.assertEqual(self.dashboard["uid"], "moni-service")
        host_var = self.dashboard["templating"]["list"][0]
        self.assertEqual(host_var["definition"], 'label_values(up{job=~"http|shop-api|postgres"}, host)')
        self.assertEqual(host_var["query"]["query"], host_var["definition"])
        role_var = self.dashboard["templating"]["list"][1]
        self.assertEqual(role_var["name"], "role")
        self.assertEqual(role_var["definition"], 'label_values(up{job="shop-api",host="$host"}, role)')
        self.assertTrue(role_var["includeAll"])

    def test_collection_panels_tell_missing_target_from_not_installed(self):
        """DSH-14: -2 = no such target for the host in the inventory, -1 = expected but lost."""
        for pid, job, text in ((8, "http", "Host này không có kiểm tra HTTP"),
                               (9, "shop-api", "Host này không chạy shop-api")):
            with self.subTest(panel=pid):
                expr = self.panels[pid]["targets"][0]["expr"]
                self.assertIn(f'moni:target_expected{{job="{job}",host="$host"}}', expr)
                self.assertTrue(expr.endswith("or on() vector(-2)"), expr)
                mapping = self.panels[pid]["fieldConfig"]["defaults"]["mappings"][0]["options"]
                self.assertEqual(mapping["-2"]["text"], text)
                self.assertEqual(mapping["-1"]["text"], "CHƯA XÁC ĐỊNH")

    def test_probes_separate_livez_and_readyz_with_unknown_fallback(self):
        live_expr = self.panels[1]["targets"][0]["expr"]
        ready_expr = self.panels[2]["targets"][0]["expr"]
        self.assertIn('module="http_live"', live_expr)
        self.assertIn('module="http_app"', ready_expr)
        for expr in (live_expr, ready_expr):
            self.assertIn('(up{job="http",host="$host"} == 1)', expr)
            self.assertIn("vector(-1)", expr)

    def test_red_slo_upstream_and_tailscale_panels(self):
        self.assertIn("slo:http_requests:rate5m", self.panels[3]["targets"][0]["expr"])
        self.assertIn("slo:http_error_ratio:rate5m", self.panels[4]["targets"][0]["expr"])
        self.assertIn("slo:http_error_ratio:rate1h", self.panels[5]["targets"][0]["expr"])
        self.assertIn("http_request_duration_seconds_bucket", self.panels[6]["targets"][0]["expr"])
        steps = [s["value"] for s in self.panels[12]["fieldConfig"]["defaults"]["thresholds"]["steps"]]
        self.assertEqual(steps, [None, 0.6, 1.44])
        # DSH-01 upstream call rate, upstream p95 latency, and Tailscale tunnel latency panels
        self.assertIn("app_upstream_requests_total", self.panels[110]["targets"][0]["expr"])
        self.assertIn("app_upstream_duration_seconds_bucket", self.panels[111]["targets"][0]["expr"])
        self.assertIn('job="vpn-tunnel"', self.panels[112]["targets"][0]["expr"])

    def test_fault_injection_and_build_info_panels(self):
        self.assertIn("app_fault_active", self.panels[105]["targets"][0]["expr"])
        self.assertIn("app_build_info", self.panels[106]["targets"][0]["expr"])
        self.assertIn("app_fault_active", self.panels[107]["targets"][0]["expr"])
        self.assertFalse(self.panels[107]["fieldConfig"]["defaults"]["custom"]["spanNulls"])

    def test_panels_do_not_overlap_or_leak_instance_or_bridge_nulls(self):
        cells = {}
        for panel in self.dashboard["panels"]:
            pos = panel["gridPos"]
            self.assertLessEqual(pos["x"] + pos["w"], 24, panel["title"])
            for x in range(pos["x"], pos["x"] + pos["w"]):
                for y in range(pos["y"], pos["y"] + pos["h"]):
                    self.assertNotIn((x, y), cells, panel["title"])
                    cells[(x, y)] = panel["title"]
            if panel["type"] == "timeseries":
                self.assertFalse(panel["fieldConfig"]["defaults"]["custom"]["spanNulls"])
            for target in panel.get("targets", []):
                self.assertNotIn("{{instance}}", target.get("legendFormat", ""))



class ContainerDashboardTests(unittest.TestCase):
    """DSH-14: only hosts with cAdvisor, and a clear text for a host without it."""

    def setUp(self):
        path = ROOT / "deploy/vm1-monitoring/grafana/dashboards/container.json"
        self.dashboard = json.loads(path.read_text(encoding="utf-8"))
        self.panels = {panel["id"]: panel for panel in self.dashboard["panels"]}

    def test_host_variable_lists_only_cadvisor_hosts(self):
        host_var = self.dashboard["templating"]["list"][0]
        self.assertEqual(host_var["definition"], 'label_values(up{job="cadvisor"}, host)')
        self.assertEqual(host_var["query"]["query"], host_var["definition"])

    def test_collection_panel_says_when_the_host_has_no_cadvisor(self):
        panel = self.panels[1]
        self.assertEqual(panel["title"], "Thu thập · cAdvisor")
        expr = panel["targets"][0]["expr"]
        self.assertTrue(expr.startswith('max(up{job="cadvisor",host="$host"})'), expr)
        self.assertIn('moni:target_expected{job="cadvisor",host="$host"}', expr)
        self.assertTrue(expr.endswith("or on() vector(-2)"), expr)
        mapping = panel["fieldConfig"]["defaults"]["mappings"][0]["options"]
        self.assertEqual({k: v["text"] for k, v in mapping.items()},
                         {"-2": "Host này không cài cAdvisor", "-1": "CHƯA XÁC ĐỊNH",
                          "0": "MẤT", "1": "ĐANG THU"})


class AllDashboardsSuiteTests(unittest.TestCase):
    FILES = ("overview.json", "host.json", "container.json", "service.json", "cloud.json", "gpu.json")
    EXPECTED_UIDS = {"moni-overview", "moni-host", "moni-container", "moni-service", "moni-cloud", "moni-gpu"}

    def setUp(self):
        dash_dir = ROOT / "deploy/vm1-monitoring/grafana/dashboards"
        self.dashboards = {
            name: json.loads((dash_dir / name).read_text(encoding="utf-8"))
            for name in self.FILES
        }

    def test_six_prometheus_dashboards_have_expected_uids_and_unified_nav_links(self):
        self.assertEqual({d["uid"] for d in self.dashboards.values()}, self.EXPECTED_UIDS)
        all_nav_uids = {"moni-overview", "moni-incidents", "moni-cloud", "moni-service", "moni-host", "moni-container", "moni-gpu", "moni-logs"}
        for name, doc in self.dashboards.items():
            with self.subTest(dashboard=name):
                urls = [link["url"] for link in doc.get("links", [])]
                for uid in all_nav_uids:
                    self.assertTrue(any(f"/d/{uid}/" in u for u in urls), f"{name} missing link to {uid}")

    def test_cloud_dashboard_contrasts_vpn_and_public_https_paths(self):
        cloud = self.dashboards["cloud.json"]
        panels = {p["id"]: p for p in cloud["panels"]}
        self.assertIn('job="icmp",host="cloud-workload"', panels[1]["targets"][0]["expr"])
        self.assertIn('path="public",module="http_live"', panels[3]["targets"][0]["expr"])
        self.assertIn('path="public",module="http_app"', panels[4]["targets"][0]["expr"])
        self.assertIn('mode="steal"', panels[13]["targets"][0]["expr"])

    def test_gpu_dashboard_uses_dcgm_metrics_and_lists_gpu_alerts(self):
        gpu = self.dashboards["gpu.json"]
        panels = {p["id"]: p for p in gpu["panels"]}
        for pid, metric in ((1, "DCGM_FI_DEV_GPU_TEMP"), (5, "DCGM_FI_DEV_ECC_DBE_VOL_TOTAL"), (6, "DCGM_FI_DEV_XID_ERRORS")):
            expr = panels[pid]["targets"][0]["expr"]
            self.assertIn(metric, expr)
            self.assertIn('job="gpu"', expr)
        self.assertIn('alertname=~"Gpu.*"', panels[21]["targets"][0]["expr"])

    def test_all_dashboards_respect_grid_legend_and_null_rules(self):
        for name, doc in self.dashboards.items():
            with self.subTest(dashboard=name):
                cells = {}
                for panel in doc["panels"]:
                    pos = panel["gridPos"]
                    self.assertLessEqual(pos["x"] + pos["w"], 24, panel["title"])
                    for x in range(pos["x"], pos["x"] + pos["w"]):
                        for y in range(pos["y"], pos["y"] + pos["h"]):
                            self.assertNotIn((x, y), cells, panel["title"])
                            cells[(x, y)] = panel["title"]
                    if panel["type"] == "timeseries":
                        self.assertFalse(panel["fieldConfig"]["defaults"]["custom"]["spanNulls"])
                    for target in panel.get("targets", []):
                        self.assertNotIn("{{instance}}", target.get("legendFormat", ""))

    def test_overview_and_container_dashboards_cover_investigation_flow(self):
        overview_panels = {p["id"]: p for p in self.dashboards["overview.json"]["panels"]}
        self.assertEqual(overview_panels[7]["targets"][0]["expr"], 'ALERTS{alertstate="firing",alertname!="Watchdog"}')
        matrix_json = json.dumps(overview_panels[8])
        self.assertIn("/d/moni-host/?var-host=", matrix_json)
        self.assertIn("/d/moni-service/?var-host=", matrix_json)
        self.assertIn("${__url_time_range}", matrix_json)
        # DSH-01 Hybrid row on Overview: VPN, On-Prem DB, catalog-api, order-api, payment-mock
        self.assertIn('job="vpn-tunnel"', overview_panels[21]["targets"][0]["expr"])
        self.assertIn('pg_up{job="postgres"}', overview_panels[22]["targets"][0]["expr"])
        self.assertIn('service="catalog-api"', overview_panels[23]["targets"][0]["expr"])
        self.assertIn('service="order-api"', overview_panels[24]["targets"][0]["expr"])
        self.assertIn('service="payment-mock"', overview_panels[25]["targets"][0]["expr"])

        container_panels = {p["id"]: p for p in self.dashboards["container.json"]["panels"]}
        self.assertIn("moni:container_expected", container_panels[5]["targets"][0]["expr"])
        self.assertIn("container_last_seen", container_panels[5]["targets"][0]["expr"])
        self.assertIn("container_spec_memory_limit_bytes", container_panels[9]["targets"][0]["expr"])
        for pid in (4, 9):
            steps = container_panels[pid]["fieldConfig"]["defaults"]["thresholds"]["steps"]
            self.assertEqual(steps[-1]["value"], 70)



INCIDENTS = ROOT / "deploy/vm1-monitoring/grafana/dashboards/incidents.json"
SEED = ROOT / "src/engine/tests/fixtures/seed_incidents.sql"
SCHEMA_PG = ROOT / "src/engine/sql/schema_pg.sql"


def sql_targets(dashboard):
    """(panel title, rawSql) of every SQL query, the incident variable included."""
    for panel in dashboard["panels"]:
        for target in panel.get("targets", []):
            if "rawSql" in target:
                yield panel["title"], target["rawSql"]
    for variable in dashboard["templating"]["list"]:
        if variable.get("type") == "query":
            yield f"variable {variable['name']}", variable["query"]


def expand_macros(sql, incident="900001", loai="real"):
    """What Grafana sends to PostgreSQL for a 7-day range, a chosen incident and type filter."""
    sql = re.sub(r"\$__timeFilter\(([^)]+)\)", r"\1 BETWEEN now() - interval '7 days' AND now()", sql)
    return sql.replace("${incident}", incident).replace("${loai}", loai)


class IncidentsDashboardTests(unittest.TestCase):
    """DSH-12: incidents, root cause and the four blast radius levels from PostgreSQL."""

    def setUp(self):
        self.dashboard = json.loads(INCIDENTS.read_text(encoding="utf-8"))
        self.panels = {panel["id"]: panel for panel in self.dashboard["panels"]}

    def test_uid_datasource_and_two_way_link_with_overview(self):
        self.assertEqual(self.dashboard["uid"], "moni-incidents")
        for panel in self.dashboard["panels"]:
            if panel["type"] == "row":
                continue
            with self.subTest(panel=panel["title"]):
                self.assertEqual(panel["datasource"]["uid"], "postgres-history")
                for target in panel["targets"]:
                    self.assertEqual(target["datasource"]["uid"], "postgres-history")
                    self.assertTrue(target["rawQuery"])
        variables = {v["name"]: v for v in self.dashboard["templating"]["list"]}
        self.assertEqual(variables["incident"]["datasource"]["uid"], "postgres-history")
        urls = [link["url"] for link in self.dashboard["links"]]
        self.assertTrue(any("/d/moni-overview/" in u for u in urls))
        overview = json.loads((ROOT / "deploy/vm1-monitoring/grafana/dashboards/overview.json").read_text(encoding="utf-8"))
        self.assertTrue(any("/d/moni-incidents/" in link["url"] for link in overview["links"]))

    def test_incident_table_has_every_column_and_the_four_levels(self):
        sql = self.panels[10]["targets"][0]["rawSql"]
        for column in ("i.id", "i.status", "i.root_cause", "i.severity", "i.t0", "i.resolved_at",
                       "i.dag_version", "i.root_locked_at", "i.impact_locked_at",
                       "i.stabilized_by_timeout"):
            self.assertIn(column, sql)
        for level in ("impacted", "degraded", "at_risk", "unknown"):
            self.assertIn(f"blast_radius_json -> '{level}'", sql)
        self.assertIn("at_risk_ttl", sql, "AT_RISK carries its TTL")
        self.assertIn("i.status = 'open'", sql, "open incidents stay listed whatever the range")
        links = json.dumps(self.panels[10]["fieldConfig"]["overrides"])
        self.assertIn("var-incident=${__value.raw}", links)

    def test_selected_incident_panels_use_incident_episodes_and_levels(self):
        episodes = self.panels[12]["targets"][0]["rawSql"]
        self.assertIn("incident_episodes", episodes)
        self.assertIn("ie.role", episodes)
        levels = self.panels[11]["targets"][0]["rawSql"]
        for label in ("IMPACTED", "DEGRADED", "AT_RISK", "UNKNOWN"):
            self.assertIn(f"'{label}'", levels)
        for sql in (episodes, levels):
            self.assertIn("NULLIF('${incident}', '')::bigint", sql, "no SQL error before a choice")

    def test_stats_cover_open_incidents_and_grouping_ratio(self):
        titles = {p["title"]: p["targets"][0]["rawSql"] for p in self.dashboard["panels"] if p["type"] == "stat"}
        self.assertIn("status = 'open'", titles["Sự cố đang mở"])
        self.assertIn("FROM episodes", titles["Tỷ lệ gom"])
        self.assertIn("FROM incidents", titles["Tỷ lệ gom"])
        self.assertIn("'Watchdog'", titles["Cảnh báo thô"], "heartbeats are not raw alerts")

    def test_panels_do_not_overlap_and_fit_the_grid(self):
        cells = {}
        for panel in self.dashboard["panels"]:
            pos = panel["gridPos"]
            self.assertLessEqual(pos["x"] + pos["w"], 24, panel["title"])
            for x in range(pos["x"], pos["x"] + pos["w"]):
                for y in range(pos["y"], pos["y"] + pos["h"]):
                    self.assertNotIn((x, y), cells, panel["title"])
                    cells[(x, y)] = panel["title"]

    def test_empty_cells_have_their_own_text(self):
        """DSH-12b: "Chưa có sự cố" only for a table without rows, not for every empty cell."""
        table = self.panels[10]
        self.assertEqual(table["fieldConfig"]["defaults"]["noValue"], "Chưa có sự cố")
        per_column = {o["matcher"]["options"]: p["value"]
                      for o in table["fieldConfig"]["overrides"] for p in o["properties"] if p["id"] == "noValue"}
        self.assertEqual(per_column["Đóng lúc"], "Đang mở")
        self.assertEqual(per_column["Chốt gốc"], "chưa chốt")
        self.assertEqual(per_column["Chốt ảnh hưởng"], "chưa chốt")
        sql = table["targets"][0]["rawSql"]
        self.assertEqual(sql.count("'—') AS"), 4, "IMPACTED/DEGRADED/AT_RISK/UNKNOWN show — when empty")
        self.assertNotIn("ELSE '' END AS", sql, "no blank strings that look like missing data")

    def test_test_incident_filter_applies_to_every_query(self):
        """E1: "Loại sự cố" (Thật/Thử nghiệm/Tất cả) filters every query through incidents_labeled."""
        variables = {v["name"]: v for v in self.dashboard["templating"]["list"]}
        self.assertEqual(variables["loai"]["current"]["value"], "real")
        self.assertEqual([o["value"] for o in variables["loai"]["options"]], ["real", "test", "all"])
        queries = [variables["incident"]["query"]] + [
            t["rawSql"] for p in self.dashboard["panels"] if p["type"] != "row" for t in p["targets"]]
        for sql in queries:
            with self.subTest(sql=sql[:60]):
                # Per-incident panels follow ${incident}, whose list is already filtered.
                self.assertTrue("${loai}" in sql or "${incident}" in sql)
                self.assertNotRegex(sql, r"FROM incidents\b(?!_labeled)")
        self.assertIn('AS "Lần thử"', self.panels[10]["targets"][0]["rawSql"])
        sql = " ".join(t["rawSql"] for t in self.panels[15]["targets"])
        self.assertIn("notification_log", sql)

    def test_seed_follows_foreign_key_order_and_covers_every_case(self):
        seed = SEED.read_text(encoding="utf-8")
        order = [seed.index(f"INSERT INTO {table} ")
                 for table in ("dag_snapshots", "episodes", "incidents", "incident_episodes")]
        self.assertEqual(order, sorted(order))
        for needle in ('"impacted": ["', '"degraded": ["', '"at_risk": ["', '"unknown": ["',
                       '"at_risk_ttl"', "'open'", "'resolved'", "'root'", "'symptom'", "anomaly:"):
            self.assertIn(needle, seed)
        self.assertEqual(seed.count("\nON CONFLICT DO NOTHING;"), 4, "safe to load twice")
        self.assertLess(seed.index("RAISE EXCEPTION"), seed.index("INSERT INTO dag_snapshots "),
                        "the guard runs before any insert")
        self.assertIn("moni.allow_seed", seed)

    def test_unseed_deletes_seed_rows_in_foreign_key_order(self):
        unseed = (SEED.parent / "unseed_incidents.sql").read_text(encoding="utf-8")
        tables = re.findall(r"^DELETE FROM (\w+)", unseed, flags=re.M)
        self.assertEqual(tables, ["notifications", "incident_episodes", "incidents", "episodes", "dag_snapshots"])
        for line in re.findall(r"^DELETE FROM .*(?:\n .*)*", unseed, flags=re.M):
            self.assertTrue("seed-dsh12" in line or "'seed-'" in line, line)


@unittest.skipUnless(os.environ.get("MONI_TEST_PG_DSN"),
                     "set MONI_TEST_PG_DSN (and psql on PATH or MONI_PSQL) to run SQL on PostgreSQL")
class IncidentsDashboardSqlTests(unittest.TestCase):
    """Every query of incidents.json runs on schema_pg.sql + seed_incidents.sql."""

    @classmethod
    def setUpClass(cls):
        cls.psql = os.environ.get("MONI_PSQL") or shutil.which("psql")
        if not cls.psql:
            raise AssertionError("MONI_TEST_PG_DSN is set but psql was not found")
        cls.schema = f"dsh12_{uuid.uuid4().hex[:8]}"
        cls.dsn = os.environ["MONI_TEST_PG_DSN"]
        cls.run_sql(f"CREATE SCHEMA {cls.schema}", search_path=False)
        cls.run_sql(SCHEMA_PG.read_text(encoding="utf-8"))
        cls.run_sql(SEED.read_text(encoding="utf-8"))
        cls.run_sql(SEED.read_text(encoding="utf-8"))  # loading twice is harmless
        # SEC-02: provision least-privilege grafana_ro (VM1) and shop_app/exporter (VM2)
        # on the real PostgreSQL 16 test database, and execute dashboard queries as grafana_ro.
        from urllib.parse import urlparse, urlunparse
        parsed = urlparse(cls.dsn)
        db_name = (parsed.path or "/moni_test").lstrip("/") or "moni_test"
        cls._run_init_script(
            ROOT / "deploy/vm1-monitoring/postgres/init/01-roles.sql",
            {"db_name": db_name, "gf_ro_pw": "ci_gf_ro_pw"},
        )
        cls._run_init_script(
            ROOT / "deploy/vm2-workload/postgres/init/01-roles.sql",
            {
                "db_name": db_name,
                "shop_pw": "ci_shop_pw",
                "exp_pw": "ci_exp_pw",
            },
        )
        cls.run_sql(
            f"GRANT USAGE ON SCHEMA {cls.schema} TO grafana_ro;"
            f" GRANT SELECT ON ALL TABLES IN SCHEMA {cls.schema} TO grafana_ro;",
            search_path=False,
        )
        host_port = f"{parsed.hostname or 'localhost'}:{parsed.port or 5432}"
        cls.ro_dsn = urlunparse((parsed.scheme, f"grafana_ro:ci_gf_ro_pw@{host_port}", parsed.path, "", "", ""))
        cls.shop_dsn = urlunparse((parsed.scheme, f"shop_app:ci_shop_pw@{host_port}", parsed.path, "", "", ""))
        cls.dashboard = json.loads(INCIDENTS.read_text(encoding="utf-8"))

    @classmethod
    def _run_init_script(cls, script_path: Path, variables: dict[str, str]):
        cmd = [cls.psql, cls.dsn, "-X", "-q", "-v", "ON_ERROR_STOP=1", "-f", str(script_path)]
        for k, v in variables.items():
            cmd.extend(["-v", f"{k}={v}"])
        done = subprocess.run(cmd, capture_output=True, env=dict(os.environ, PGCLIENTENCODING="UTF8"), timeout=60)
        if done.returncode != 0:
            raise AssertionError(done.stderr.decode("utf-8", "replace"))

    @classmethod
    def tearDownClass(cls):
        if getattr(cls, "schema", None) and getattr(cls, "psql", None):
            cls.run_sql(f"DROP SCHEMA IF EXISTS {cls.schema} CASCADE", search_path=False)

    @classmethod
    def run_sql(cls, sql, search_path=True, dsn=None):
        env = dict(os.environ, PGCLIENTENCODING="UTF8")
        if search_path:
            env["PGOPTIONS"] = f"-c search_path={cls.schema}"
        done = subprocess.run(
            [cls.psql, dsn or cls.dsn, "-X", "-q", "-A", "-t", "-F", "|", "-v", "ON_ERROR_STOP=1"],
            input=sql.encode("utf-8"), capture_output=True, env=env, timeout=60)
        if done.returncode != 0:
            raise AssertionError(done.stderr.decode("utf-8", "replace") + "\n--- SQL:\n" + sql)
        return [line.split("|") for line in done.stdout.decode("utf-8").splitlines() if line]

    def query(self, title, incident="900001"):
        sql = dict(sql_targets(self.dashboard))[title]
        return self.run_sql(expand_macros(sql, incident), dsn=self.ro_dsn)

    def test_every_query_runs(self):
        for title, sql in sql_targets(self.dashboard):
            with self.subTest(panel=title):
                for loai in ("real", "test", "all"):
                    self.run_sql(expand_macros(sql, loai=loai), dsn=self.ro_dsn)
                self.run_sql(expand_macros(sql, incident=""), dsn=self.ro_dsn)  # no incident chosen yet

    def test_sec02_least_privilege_roles_forbid_copy_program_and_writes(self):
        # shop_app can CRUD products, stock and orders, but cannot run COPY PROGRAM or CREATE in public
        seeded = self.run_sql("SELECT count(*) FROM public.products;", search_path=False, dsn=self.shop_dsn)
        self.assertEqual(int(seeded[0][0]), 50)
        self.run_sql("UPDATE public.products SET price_cents = price_cents WHERE id = 1;", search_path=False, dsn=self.shop_dsn)
        self.run_sql("UPDATE public.stock SET available = 119 WHERE product_id = 1;", search_path=False, dsn=self.shop_dsn)
        self.run_sql(
            "INSERT INTO public.orders (product_id, qty, amount_cents, payment_tx, status)"
            " VALUES (1, 1, 8600, 'tx-ci', 'paid');",
            search_path=False,
            dsn=self.shop_dsn,
        )
        self.run_sql("SELECT count(*) FROM public.orders;", search_path=False, dsn=self.shop_dsn)
        with self.assertRaises(AssertionError) as copy_err:
            self.run_sql("COPY (SELECT 1) TO PROGRAM 'id';", search_path=False, dsn=self.shop_dsn)
        self.assertRegex(str(copy_err.exception).lower(), r"permission denied|must be superuser")
        with self.assertRaises(AssertionError) as create_err:
            self.run_sql("CREATE TABLE public.shop_app_probe (id int);", search_path=False, dsn=self.shop_dsn)
        self.assertIn("permission denied", str(create_err.exception).lower())

        # grafana_ro can SELECT incidents, but cannot mutate or run COPY PROGRAM
        with self.assertRaises(AssertionError):
            self.run_sql("DELETE FROM incidents;", dsn=self.ro_dsn)
        with self.assertRaises(AssertionError) as gf_copy_err:
            self.run_sql("COPY (SELECT 1) TO PROGRAM 'id';", dsn=self.ro_dsn)
        self.assertRegex(str(gf_copy_err.exception).lower(), r"permission denied|must be superuser|read-only")

    def test_seed_refuses_a_database_with_real_incidents_and_unseed_keeps_them(self):
        """DSH-12b on its own schema: one real incident (id 1) next to the seed."""
        schema = f"dsh12b_{uuid.uuid4().hex[:8]}"
        cls = type(self)
        saved, cls.schema = cls.schema, schema
        try:
            cls.run_sql(f"CREATE SCHEMA {schema}", search_path=False)
            cls.run_sql(SCHEMA_PG.read_text(encoding="utf-8"))
            cls.run_sql("INSERT INTO dag_snapshots VALUES ('real', '{}', now());"
                        " INSERT INTO incidents (root_cause, dag_version, t0, created_at, updated_at)"
                        " VALUES ('moni-proxy', 'real', now(), now(), now());")
            seed = SEED.read_text(encoding="utf-8")
            with self.assertRaises(AssertionError) as refused:
                cls.run_sql(seed)
            self.assertIn("moni.allow_seed", str(refused.exception))
            self.assertEqual(cls.run_sql("SELECT count(*) FROM incidents"), [["1"]], "nothing loaded")

            cls.run_sql("SET moni.allow_seed = 'on';\n" + seed)
            self.assertEqual(cls.run_sql("SELECT count(*) FROM incidents"), [["8"]])

            cls.run_sql((SEED.parent / "unseed_incidents.sql").read_text(encoding="utf-8"))
            self.assertEqual(cls.run_sql("SELECT id, root_cause FROM incidents"), [["1", "moni-proxy"]])
            self.assertEqual(cls.run_sql("SELECT count(*) FROM episodes"), [["0"]])
            self.assertEqual(cls.run_sql("SELECT dag_version FROM dag_snapshots"), [["real"]])
        finally:
            cls.run_sql(f"DROP SCHEMA IF EXISTS {schema} CASCADE", search_path=False)
            cls.schema = saved

    def test_stats_on_the_seed(self):
        self.assertEqual(self.query("Sự cố đang mở"), [["4"]])
        self.assertEqual(self.query("Sự cố"), [["7"]])
        self.assertEqual(self.query("Cảnh báo thô"), [["11"]])
        self.assertEqual(self.query("Tỷ lệ gom"), [["1.57"]])
        self.assertEqual(self.query("Chốt do hết giờ chờ"), [["16.7"]])

    def test_incident_table_splits_the_four_levels_with_ttl(self):
        rows = {row[0]: row for row in self.query("Sự cố (đang mở và trong khoảng thời gian)")}
        self.assertEqual(list(rows)[:4], ["900006", "900003", "900002", "900001"], "open first, newest first")
        impacted, degraded, at_risk, unknown = 6, 7, 8, 9
        self.assertEqual(rows["900001"][impacted], "inventory-api")
        self.assertEqual(rows["900002"][degraded], "dc01-srv01")
        self.assertEqual(rows["900003"][at_risk], "dc01-srv01 (TTL = 12m30s), pdu-b (TTL = ?)")
        self.assertEqual(rows["900004"][unknown], "cadvisor, node-exporter")
        self.assertEqual(rows["900005"][12], "hết giờ chờ")
        self.assertNotIn("FLAPPING", rows["900005"], "CLN-01: no Flapping column")
        self.assertEqual(rows["900006"][impacted:unknown + 1], ["—", "—", "—", "—"], "anomaly: no blast radius")
        self.assertEqual(rows["900001"][degraded], "—")
        self.assertEqual(rows["900001"][5], "", "open: NULL, shown as 'Đang mở' by the column override")

    def test_selected_incident_levels_and_episodes(self):
        levels = self.query("Vùng ảnh hưởng của sự cố #${incident}", incident="900003")
        self.assertEqual(levels, [["IMPACTED", "0", "—"], ["DEGRADED", "0", "—"],
                                  ["AT_RISK", "2", "dc01-srv01 (TTL = 12m30s), pdu-b (TTL = ?)"],
                                  ["UNKNOWN", "0", "—"]])
        episodes = self.query("Cảnh báo thành phần của sự cố #${incident}", incident="900001")
        self.assertEqual([(r[0], r[1], r[2], r[4]) for r in episodes],
                         [("root", "ServiceHttpDown", "moni-proxy", "down"),
                          ("symptom", "ServiceHttpDown", "inventory-api", "down"),
                          ("symptom", "ServiceSloFastBurn", "inventory-api", "anomaly")])
        self.assertEqual(self.query("Cảnh báo thành phần của sự cố #${incident}", incident=""), [])


if __name__ == "__main__":
    unittest.main()


class LogsDashboardTests(unittest.TestCase):
    """LOG-03: Loki datasource + Logs dashboard opened by the Engine's card link."""

    def setUp(self):
        self.dash = json.loads((ROOT / "deploy/vm1-monitoring/grafana/dashboards/logs.json").read_text(encoding="utf-8"))

    def test_uid_variables_and_loki_queries(self):
        self.assertEqual(self.dash["uid"], "moni-logs")
        self.assertEqual([v["name"] for v in self.dash["templating"]["list"]], ["host", "service"])
        exprs = [t["expr"] for p in self.dash["panels"] for t in p["targets"]]
        self.assertIn('{host=~"$host", service=~"$service"}', exprs)
        self.assertTrue(any("count_over_time" in e and "(?i)error|fatal|exception" in e for e in exprs))
        for panel in self.dash["panels"]:
            self.assertEqual(panel["datasource"]["uid"], "moni-loki")

    def test_datasource_provisioned_with_matching_uid(self):
        ds = (ROOT / "deploy/vm1-monitoring/grafana/provisioning/datasources/loki.yaml").read_text(encoding="utf-8")
        self.assertIn("uid: moni-loki", ds)
        self.assertIn("url: http://loki:3100", ds)
