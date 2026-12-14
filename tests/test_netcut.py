"""L36: deploy/vm2-workload/chaos/netcut.sh against a fake iptables (no root, no kernel)."""

import json
import os
import pathlib
import subprocess
import tempfile
import textwrap
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "deploy/vm2-workload/chaos/netcut.sh"

FAKE_IPTABLES = textwrap.dedent('''\
    #!/usr/bin/env python3
    import json, os, sys
    path = os.environ["FAKE_IPT_STATE"]
    st = json.load(open(path)) if os.path.exists(path) else {"INPUT": ["-j ts-input", "-j ACCEPT-LAN"], "DOCKER-USER": ["-j RETURN"]}
    a = sys.argv[1:]
    if a[0] == "-n": a = a[1:]
    if a[0] == "-v": a = a[1:]
    op, chain, rule = a[0], a[1] if len(a) > 1 else None, " ".join(a[2:])
    def save(): json.dump(st, open(path, "w"))
    if op == "-L":
        sys.exit(0 if chain in st else 1)
    if op == "-N":
        if chain in st: sys.exit(1)
        st[chain] = []; save(); sys.exit(0)
    if op == "-X":
        refs = [c for c, rules in st.items() if any(r == "-j " + chain for r in rules)]
        if refs or st.get(chain): sys.exit(1)
        st.pop(chain, None); save(); sys.exit(0)
    if op == "-F":
        st[chain] = []; save(); sys.exit(0)
    if chain not in st: sys.exit(1)
    if op == "-A":
        st[chain].append(rule); save(); sys.exit(0)
    if op == "-I":
        pos, rule = int(a[2]), " ".join(a[3:])
        st[chain].insert(pos - 1, rule); save(); sys.exit(0)
    if op == "-C":
        sys.exit(0 if rule in st[chain] else 1)
    if op == "-D":
        if rule not in st[chain]: sys.exit(1)
        st[chain].remove(rule); save(); sys.exit(0)
    sys.exit(2)
''')


class NetcutTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = pathlib.Path(tmp.name)
        bindir = self.dir / "bin"
        bindir.mkdir()
        (bindir / "iptables").write_text(FAKE_IPTABLES)
        for name, body in {"nohup": 'echo "$@" >> "$FAKE_GUARD"', "pkill": "exit 1",
                           "systemd-cat": "cat >/dev/null"}.items():
            (bindir / name).write_text(f"#!/usr/bin/env bash\n{body}\n")
        for f in bindir.iterdir():
            f.chmod(0o755)
        self.state = self.dir / "ipt.json"
        self.guard = self.dir / "guard.txt"
        self.env = dict(os.environ, PATH=f"{bindir}:{os.environ['PATH']}", FAKE_IPT_STATE=str(self.state),
                        FAKE_GUARD=str(self.guard), MONI_NETCUT_LOG=str(self.dir / "log"))

    def run_netcut(self, *args):
        return subprocess.run(["bash", str(SCRIPT), *args], env=self.env, capture_output=True, text=True)

    def rules(self):
        return json.loads(self.state.read_text())

    @unittest.skipUnless(os.geteuid() == 0, "netcut.sh refuses to run without root")
    def test_icmp_mode_drops_only_echo_requests_and_keeps_ssh(self):
        r = self.run_netcut("icmp", "start", "300", "192.0.2.10", "198.51.100.7")
        self.assertEqual(r.returncode, 0, r.stderr)
        st = self.rules()
        self.assertEqual(st["INPUT"][0], "-j MONI_NETCUT_IN")
        self.assertEqual(st["MONI_NETCUT_IN"][0], "-p tcp --dport 22 -j RETURN")
        self.assertIn("-s 192.0.2.10 -p icmp --icmp-type echo-request -j DROP", st["MONI_NETCUT_IN"])
        self.assertFalse([x for x in st["MONI_NETCUT_IN"] if "-p tcp -j DROP" in x])
        self.assertNotIn("MONI_NETCUT_FWD", st)
        self.assertIn("sleep 300", self.guard.read_text())

    @unittest.skipUnless(os.geteuid() == 0, "netcut.sh refuses to run without root")
    def test_full_mode_cuts_tcp_and_docker_ports_but_not_ssh(self):
        r = self.run_netcut("full", "start", "240", "192.0.2.10")
        self.assertEqual(r.returncode, 0, r.stderr)
        st = self.rules()
        self.assertEqual(st["MONI_NETCUT_IN"], ["-p tcp --dport 22 -j RETURN",
                                                "-s 192.0.2.10 -p icmp -j DROP",
                                                "-s 192.0.2.10 -p tcp -j DROP"])
        self.assertEqual(st["DOCKER-USER"][0], "-j MONI_NETCUT_FWD")
        self.assertEqual(st["MONI_NETCUT_FWD"], ["-s 192.0.2.10 -p tcp -j DROP"])
        self.assertFalse([x for c in st.values() for x in c if "ESTABLISHED" in x])

    @unittest.skipUnless(os.geteuid() == 0, "netcut.sh refuses to run without root")
    def test_stop_restores_exactly_the_original_chains(self):
        self.run_netcut("full", "start", "240", "192.0.2.10")
        r = self.run_netcut("stop")
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(self.rules(), {"INPUT": ["-j ts-input", "-j ACCEPT-LAN"], "DOCKER-USER": ["-j RETURN"]})

    @unittest.skipUnless(os.geteuid() == 0, "netcut.sh refuses to run without root")
    def test_start_twice_does_not_stack_rules(self):
        self.run_netcut("icmp", "start", "300", "192.0.2.10")
        self.run_netcut("icmp", "start", "300", "192.0.2.10")
        self.assertEqual(self.rules()["INPUT"].count("-j MONI_NETCUT_IN"), 1)

    @unittest.skipUnless(os.geteuid() == 0, "netcut.sh refuses to run without root")
    def test_bad_input_changes_nothing(self):
        for args in (("full", "start", "9999", "192.0.2.10"), ("full", "start", "240", "127.0.0.1"),
                     ("full", "start", "240", "1.2.3.400"), ("full", "start", "240"),
                     ("full", "start", "240", "1.2.3.4;reboot")):
            r = self.run_netcut(*args)
            self.assertEqual(r.returncode, 2, args)
            self.assertFalse(self.state.exists(), args)


if __name__ == "__main__":
    unittest.main()
