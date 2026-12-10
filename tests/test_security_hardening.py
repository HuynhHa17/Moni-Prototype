"""Security hardening verification suite for Ticket 1 (SEC-00..SEC-09)."""

from __future__ import annotations

import importlib.util
import logging
import os
from pathlib import Path
import re
import sys
import tempfile
import types
import unittest

ROOT = Path(__file__).resolve().parents[1]
WEBHOOK_DIR = ROOT / "src/engine"


class SecurityHardeningTests(unittest.TestCase):
    def test_sec00_no_t3_micro_remains_in_deploy_or_docs(self):
        offenders: list[str] = []
        for folder in ("deploy", "docs"):
            for p in sorted((ROOT / folder).rglob("*")):
                if not p.is_file() or p.suffix not in (".md", ".yml", ".yaml", ".json", ".sh"):
                    continue
                for line_no, line in enumerate(p.read_text(encoding="utf-8").splitlines(), 1):
                    if re.search(r"\bt3\.micro\b", line, re.IGNORECASE):
                        offenders.append(f"{p.relative_to(ROOT)}:{line_no}: {line.strip()}")
        self.assertEqual(offenders, [], "Found stale t3.micro references:\n" + "\n".join(offenders))

    def test_sec01_no_wildcard_0000_bind_in_env_example_or_compose_files(self):
        env_ex = (ROOT / ".env.example").read_text(encoding="utf-8")
        for line_no, line in enumerate(env_ex.splitlines(), 1):
            stripped = line.strip()
            if not stripped or stripped.startswith("#"):
                continue
            self.assertNotIn("0.0.0.0", stripped, f".env.example:{line_no} binds to 0.0.0.0")

        compose_files = sorted((ROOT / "deploy").rglob("compose.yaml"))
        self.assertGreaterEqual(len(compose_files), 3)
        for cf in compose_files:
            text = cf.read_text(encoding="utf-8")
            self.assertNotIn("0.0.0.0", text, f"{cf.relative_to(ROOT)} contains 0.0.0.0 fallback")
            # Every port mapping entry `- "..."` must explicitly include an IP/variable prefix (`ip:host:container`)
            in_ports = False
            for line_no, raw in enumerate(text.splitlines(), 1):
                s = raw.strip()
                if s == "ports:":
                    in_ports = True
                    continue
                if in_ports:
                    if s.startswith("- "):
                        val = s[2:].strip().strip('"').strip("'")
                        self.assertGreaterEqual(
                            val.count(":"),
                            2,
                            f"{cf.relative_to(ROOT)}:{line_no} publishes port on implicit 0.0.0.0: {val}",
                        )
                    elif s and not s.startswith("#"):
                        in_ports = False

        vm2_compose = (ROOT / "deploy/vm2-workload/compose.yaml").read_text(encoding="utf-8")
        self.assertIn("--web.listen-address=${WORKLOAD_APP_BIND_IP", vm2_compose)

    def test_sec02_least_privilege_roles_wired_for_grafana_app_and_exporter(self):
        gf_ds = (ROOT / "deploy/vm1-monitoring/grafana/provisioning/datasources/postgres.yaml").read_text(encoding="utf-8")
        self.assertIn("user: grafana_ro", gf_ds)
        self.assertIn("password: ${GRAFANA_PG_PASSWORD}", gf_ds)
        self.assertNotIn("${POSTGRES_USER}", gf_ds)

        vm2_compose = (ROOT / "deploy/vm2-workload/compose.yaml").read_text(encoding="utf-8")
        self.assertIn("${WORKLOAD_TS_IP:?WORKLOAD_TS_IP", vm2_compose)
        self.assertIn("postgresql://exporter:${WORKLOAD_PG_EXPORTER_PASSWORD", vm2_compose)
        self.assertTrue((ROOT / "deploy/vm1-monitoring/postgres/init/01-roles.sql").is_file())
        self.assertTrue((ROOT / "deploy/vm2-workload/postgres/init/01-roles.sql").is_file())

        ec2_compose = (ROOT / "deploy/ec2-cloud/compose.yaml").read_text(encoding="utf-8")
        self.assertEqual(ec2_compose.count("postgresql://shop_app@${WORKLOAD_TS_IP"), 2)
        self.assertEqual(ec2_compose.count('POSTGRES_PASSWORD_FILE: "/run/secrets/shop_db_password"'), 2)

    def test_sec03_compose_secrets_fail_closed_without_change_me_fallbacks(self):
        for cf in sorted((ROOT / "deploy").rglob("compose.yaml")):
            text = cf.read_text(encoding="utf-8")
            self.assertNotIn("CHANGE_ME_GRAFANA", text, str(cf))
            self.assertNotIn("CHANGE_ME_POSTGRES", text, str(cf))
            self.assertNotIn("CHANGE_ME_WORKLOAD_PG", text, str(cf))

        vm1_compose = (ROOT / "deploy/vm1-monitoring/compose.yaml").read_text(encoding="utf-8")
        for var in ("GF_SECURITY_ADMIN_PASSWORD", "POSTGRES_PASSWORD", "GRAFANA_PG_PASSWORD"):
            self.assertIn(f"${{{var}:?", vm1_compose)

        vm2_compose = (ROOT / "deploy/vm2-workload/compose.yaml").read_text(encoding="utf-8")
        for var in (
            "WORKLOAD_TS_IP",
            "WORKLOAD_PG_PASSWORD",
            "WORKLOAD_PG_SHOP_PASSWORD",
            "WORKLOAD_PG_EXPORTER_PASSWORD",
        ):
            self.assertIn(f"${{{var}:?", vm2_compose)

    def test_sec04_caddyfile_restricts_deadman_ping_method_and_16kb_body(self):
        caddy = (ROOT / "deploy/ec2-cloud/Caddyfile").read_text(encoding="utf-8")
        self.assertIn("max_size 16KB", caddy)
        self.assertIn("method POST", caddy)
        self.assertIn("timeouts", caddy)

    def test_sec05_engine_reads_telegram_token_from_file_and_warns_on_env_fallback(self):
        vm1_compose = (ROOT / "deploy/vm1-monitoring/compose.yaml").read_text(encoding="utf-8")
        self.assertIn("TELEGRAM_BOT_TOKEN_FILE: /run/secrets/telegram_bot_token", vm1_compose)
        self.assertIn("./alertmanager/telegram_bot_token:/run/secrets/telegram_bot_token:ro", vm1_compose)
        self.assertNotIn("TELEGRAM_BOT_TOKEN:", vm1_compose)

        if str(WEBHOOK_DIR) not in sys.path:
            sys.path.insert(0, str(WEBHOOK_DIR))
        import engine as engine_mod
        from delivery.notifier import LogOnlyTelegram, TelegramClient

        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "sec05.db")
            tok_file = Path(tmp) / "tg_tok"
            tok_file.write_text("123456789:test_secret_from_file\n", encoding="utf-8")

            saved = {k: os.environ.get(k) for k in ("TELEGRAM_BOT_TOKEN", "TELEGRAM_BOT_TOKEN_FILE", "TELEGRAM_CHAT_ID")}
            try:
                # 1. File-based secret -> uses TelegramClient without warning
                os.environ.pop("TELEGRAM_BOT_TOKEN", None)
                os.environ["TELEGRAM_BOT_TOKEN_FILE"] = str(tok_file)
                os.environ["TELEGRAM_CHAT_ID"] = "-100999"
                eng = engine_mod.Engine.from_env(db_path)
                self.assertIsInstance(eng.notifier.telegram.client, TelegramClient)

                # 2. Placeholder file (`000000000:...`) -> treated as unconfigured LogOnlyTelegram
                tok_file.write_text("000000000:placeholder-token\n", encoding="utf-8")
                eng_ph = engine_mod.Engine.from_env(db_path)
                self.assertIsInstance(eng_ph.notifier.telegram.client, LogOnlyTelegram)

                # 3. Legacy env fallback -> logs SEC-05 deprecation warning
                os.environ.pop("TELEGRAM_BOT_TOKEN_FILE", None)
                os.environ["TELEGRAM_BOT_TOKEN"] = "123456789:legacy_env_tok"
                with self.assertLogs("webhook", level=logging.WARNING) as cm:
                    eng_legacy = engine_mod.Engine.from_env(db_path)
                self.assertIsInstance(eng_legacy.notifier.telegram.client, TelegramClient)
                self.assertTrue(any("SEC-05" in m for m in cm.output))
            finally:
                for k, v in saved.items():
                    if v is None:
                        os.environ.pop(k, None)
                    else:
                        os.environ[k] = v

    def test_sec08_fault_token_uses_0600_header_file_not_cli_bearer_flag(self):
        demo_sh = (ROOT / "demo.sh").read_text(encoding="utf-8")
        self.assertNotIn("Authorization: Bearer ${FAULT_TOKEN}", demo_sh)
        self.assertIn('-H @"$hdr_file"', demo_sh)

        spec = importlib.util.spec_from_file_location("eval_benchmark_sec08", ROOT / "src/tools/eval_benchmark.py")
        mod = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = mod
        spec.loader.exec_module(mod)

        with tempfile.TemporaryDirectory() as tmp:
            tf = Path(tmp) / "fault.tok"
            tf.write_text("tok-from-file\n", encoding="utf-8")
            args = types.SimpleNamespace(fault_token_file=tf, fault_token="")
            resolved, is_tmp = mod._resolve_fault_token_file(args)
            self.assertEqual(Path(resolved), tf.resolve())
            self.assertFalse(is_tmp)

            args_legacy = types.SimpleNamespace(fault_token_file=None, fault_token="legacy-tok")
            tmp_tok, is_tmp2 = mod._resolve_fault_token_file(args_legacy)
            try:
                self.assertTrue(is_tmp2)
                self.assertEqual(Path(tmp_tok).read_text(encoding="utf-8").strip(), "legacy-tok")
            finally:
                Path(tmp_tok).unlink(missing_ok=True)

    def test_sec09_supply_chain_digests_and_ci_hardening(self):
        ci_text = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
        self.assertIn("permissions:\n  contents: read", ci_text)
        self.assertIn("gitleaks", ci_text)
        self.assertIn("aquasecurity/trivy-action@", ci_text)
        # No unpinned `@v4` or `@v5` action tags left
        self.assertIsNone(re.search(r"uses:\s+\S+@v\d+\b", ci_text))

        # Every external image in deploy/**/compose.yaml must be pinned by @sha256:
        for cf in sorted((ROOT / "deploy").rglob("compose.yaml")):
            for line_no, line in enumerate(cf.read_text(encoding="utf-8").splitlines(), 1):
                m = re.match(r"^\s*image:\s*(\S+)\s*$", line)
                if not m:
                    continue
                img = m.group(1)
                if img.endswith(":local"):
                    continue
                self.assertIn("@sha256:", img, f"{cf.relative_to(ROOT)}:{line_no} image not pinned by digest: {img}")


    def test_simp01_vm2_postgres_uses_stock_entrypoint(self):
        compose = (ROOT / "deploy/vm2-workload/compose.yaml").read_text(encoding="utf-8")
        self.assertNotIn("entrypoint-wrap", compose)
        self.assertNotIn("hba_file", compose)
        self.assertFalse((ROOT / "deploy/vm2-workload/postgres/entrypoint-wrap.sh").exists())
        # Port stays on the VM2 Tailscale IP only, and auth stays scram-sha-256.
        self.assertIn('"${WORKLOAD_TS_IP:?WORKLOAD_TS_IP chưa đặt trong .env}:5432:5432"', compose)
        self.assertIn('POSTGRES_INITDB_ARGS: "--auth-host=scram-sha-256 --auth-local=scram-sha-256"', compose)


    def test_fix_gid_engine_user_has_fixed_gid_10001(self):
        dockerfile = (ROOT / "src/engine/Dockerfile").read_text(encoding="utf-8")
        self.assertIn("groupadd --system --gid 10001 webhook", dockerfile)
        self.assertIn("--uid 10001 --gid 10001", dockerfile)

    def test_bak01_vm2_has_no_pg_backup(self):
        vm2_compose = (ROOT / "deploy/vm2-workload/compose.yaml").read_text(encoding="utf-8")
        self.assertNotIn("pg-backup", vm2_compose)
        self.assertNotIn("WORKLOAD_PG_BACKUP_PASSWORD", vm2_compose)
        self.assertNotIn("textfile", vm2_compose)
        self.assertNotIn("WORKLOAD_PG_BACKUP_PASSWORD", (ROOT / ".env.example").read_text(encoding="utf-8"))
        self.assertFalse((ROOT / "deploy/vm2-workload/backup").exists())

    def test_fix_inv_bootstrap_rejects_old_architecture_inventory(self):
        s = (ROOT / "bootstrap.sh").read_text(encoding="utf-8")
        self.assertIn("grep -Eq \"items" "-api|ng" "inx\" \"$INVENTORY_FILE\"", s)


if __name__ == "__main__":
    unittest.main()
