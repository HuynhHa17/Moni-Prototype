"""Tests for dag.py and correlator.py (spec v12, sections 5.1 to 5.3)."""

import pathlib
import random
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from core import dag as dagmod  # noqa: E402
from core.correlator import (  # noqa: E402
    DEGRADED, DOWN, HEALTHY, IMPACTED, NONE, UNKNOWN, UP,
    attribute, evaluate, find_roots,
)

MIN = 60


def reference_topology():
    """Two redundant feeds behind one host, beside the cloud branch."""
    return dagmod.load_topology({"nodes": [
        {"id": "feed-a", "kind": "power"},
        {"id": "feed-b", "kind": "power"},
        {"id": "rail-a", "depends_on": ["feed-a"]},
        {"id": "rail-b", "depends_on": ["feed-b"]},
        {"id": "srv-01", "gate": "K_OF_N", "k": 1, "depends_on": ["rail-a", "rail-b"]},
        {"id": "vpn-tunnel"},
        {"id": "cloud-workload", "observed_via": ["vpn-tunnel"]},
    ]})


def chain(gate="ALL", k=None, parents=2, delay=0):
    nodes = [{"id": f"p{i}"} for i in range(parents)]
    child = {"id": "child", "gate": gate, "depends_on": [f"p{i}" for i in range(parents)],
             "propagation_delay": delay}
    if k is not None:
        child["k"] = k
    return dagmod.load_topology({"nodes": nodes + [child]})


class DagTests(unittest.TestCase):
    def test_cycle_is_rejected_with_the_nodes_on_it(self):
        with self.assertRaisesRegex(dagmod.DagError, "cycle through: a, b"):
            dagmod.load_topology({"nodes": [
                {"id": "a", "depends_on": ["b"]},
                {"id": "b", "depends_on": ["a"]},
                {"id": "c"},
            ]})

    def test_cycle_through_an_observation_edge_is_rejected(self):
        with self.assertRaises(dagmod.DagError):
            dagmod.load_topology({"nodes": [
                {"id": "a", "observed_via": ["b"]},
                {"id": "b", "depends_on": ["a"]},
            ]})

    def test_invalid_declarations_are_rejected(self):
        bad = [
            [{"id": "a", "depends_on": ["missing"]}],
            [{"id": "a", "depends_on": ["a"]}],
            [{"id": "a"}, {"id": "a"}],
            [{"id": "p"}, {"id": "a", "gate": "K_OF_N", "k": 2, "depends_on": ["p"]}],
            [{"id": "p"}, {"id": "a", "gate": "K_OF_N", "depends_on": ["p"]}],
            [{"id": "a", "gate": "MOST"}],
            [{"id": "p"}, {"id": "a", "depends_on": ["p"], "observed_via": ["p"]}],
            [{"id": "p"}, {"id": "a", "depends_on": ["p"], "propagation_delay": -1}],
        ]
        for nodes in bad:
            with self.subTest(nodes=nodes), self.assertRaises(dagmod.DagError):
                dagmod.load_topology({"nodes": nodes})

    def test_observation_edge_is_not_counted_by_the_gate(self):
        dag = reference_topology()
        self.assertEqual(dag.parents("cloud-workload"), [])
        self.assertEqual(dag.observed_via("cloud-workload"), ["vpn-tunnel"])

    def test_dag_version_is_stable_and_order_independent(self):
        dag = reference_topology()
        shuffled = dagmod.load_topology({"nodes": [
            {"id": "cloud-workload", "observed_via": ["vpn-tunnel"]},
            {"id": "srv-01", "gate": "k_of_n", "k": 1, "depends_on": ["rail-b", "rail-a"]},
            {"id": "rail-b", "depends_on": ["feed-b"]},
            {"id": "rail-a", "depends_on": ["feed-a"]},
            {"id": "vpn-tunnel"},
            {"id": "feed-b", "kind": "power"},
            {"id": "feed-a", "kind": "power"},
        ]})
        self.assertEqual(dag.version, shuffled.version)
        self.assertRegex(dag.version, r"^[0-9a-f]{12}$")
        changed = dagmod.load_topology({"nodes": [
            {"id": "feed-a"}, {"id": "rail-a", "depends_on": ["feed-a"], "propagation_delay": 5},
        ]})
        same_but_no_delay = dagmod.load_topology({"nodes": [
            {"id": "feed-a"}, {"id": "rail-a", "depends_on": ["feed-a"]},
        ]})
        self.assertNotEqual(changed.version, same_but_no_delay.version)

    def test_json_round_trip_keeps_the_version(self):
        dag = reference_topology()
        again = dagmod.load_json(dag.to_json())
        self.assertEqual(again.version, dag.version)
        tampered = dag.to_json()
        tampered["dag_version"] = "000000000000"
        with self.assertRaisesRegex(dagmod.DagError, "mismatch"):
            dagmod.load_json(tampered)


class EvaluateTests(unittest.TestCase):
    def test_gates_all_any_k_of_n(self):
        cases = [
            ("ALL", None, [DOWN, UP, UP], {IMPACTED}),
            ("ANY", None, [DOWN, DOWN, UP], {DEGRADED}),
            ("ANY", None, [DOWN, DOWN, DOWN], {IMPACTED}),
            ("K_OF_N", 2, [DOWN, UP, UP], {DEGRADED}),
            ("K_OF_N", 2, [DOWN, DOWN, UP], {IMPACTED}),
        ]
        for gate, k, parents, expected in cases:
            with self.subTest(gate=gate, k=k, parents=parents):
                dag = chain(gate, k, parents=3)
                obs = {f"p{i}": state for i, state in enumerate(parents)}
                self.assertEqual(evaluate(dag, obs)["child"].labels, frozenset(expected))

    def test_degraded_needs_a_confirmed_down_parent(self):
        dag = chain("K_OF_N", 1)
        verdict = evaluate(dag, {"p0": UNKNOWN, "p1": UP})["child"]
        self.assertEqual(verdict.labels, frozenset({HEALTHY}))
        self.assertTrue(verdict.redundancy_unverified)
        verdict = evaluate(dag, {"p0": DOWN, "p1": UP})["child"]
        self.assertEqual(verdict.labels, frozenset({DEGRADED}))
        self.assertFalse(verdict.redundancy_unverified)

    def test_unknown_parent_makes_the_child_unknown_not_impacted(self):
        verdict = evaluate(chain("ALL", parents=1), {"p0": UNKNOWN})["child"]
        self.assertEqual(verdict.labels, frozenset({UNKNOWN}))

    def test_merge_table(self):
        dag = chain("ALL", parents=1)
        rows = [
            ({"p0": UP, "child": DOWN}, {IMPACTED}, False),
            ({"p0": DOWN, "child": UP}, {HEALTHY}, True),          # topology_mismatch
            ({"p0": UNKNOWN, "child": UP}, {HEALTHY}, False),
            ({"p0": UP, "child": UP}, {HEALTHY}, False),
            ({"p0": DOWN, "child": UNKNOWN}, {IMPACTED}, False),
            ({"p0": DOWN, "child": NONE}, {IMPACTED}, False),
        ]
        for obs, expected, mismatch in rows:
            with self.subTest(obs=obs):
                verdict = evaluate(dag, obs)["child"]
                self.assertEqual(verdict.labels, frozenset(expected))
                self.assertEqual(verdict.topology_mismatch, mismatch)

    def test_vpn_down_does_not_change_the_cloud_workload_gate(self):
        verdicts = evaluate(reference_topology(), {"vpn-tunnel": DOWN, "cloud-workload": UP})
        self.assertEqual(verdicts["cloud-workload"].labels, frozenset({HEALTHY}))


class AttributeTests(unittest.TestCase):
    def test_reference_scenario_matches_the_spec(self):
        """feed-b down while feed-a holds the host, and the VPN split."""
        obs = {
            "feed-a": UP,
            "feed-b": DOWN,
            "rail-a": UP,
            "rail-b": DOWN,
            "srv-01": UP,
            "vpn-tunnel": DOWN,
            "cloud-workload": UP,
        }
        result = attribute(reference_topology(), obs)
        self.assertEqual(sorted(result.roots), ["feed-b", "vpn-tunnel"])
        expected = {
            "feed-b": {"root_cause": "feed-b", "impacted": ["rail-b"], "degraded": ["srv-01"],
                       "unknown": []},
            "vpn-tunnel": {"root_cause": "vpn-tunnel", "impacted": [], "degraded": [], "unknown": []},
        }
        for root, incident in expected.items():
            self.assertEqual(result.incident(root), incident)
        self.assertEqual(result.overdetermined, set())

    def test_two_parents_down_on_an_all_gate_go_to_both_roots(self):
        dag = chain("ALL")
        result = attribute(dag, {"p0": DOWN, "p1": DOWN})
        self.assertEqual(result.impact, {"p0": {("child", IMPACTED)}, "p1": {("child", IMPACTED)}})
        self.assertEqual(result.overdetermined, {("child", IMPACTED)})

    def test_symptom_below_a_root_is_not_a_root(self):
        dag = reference_topology()
        self.assertEqual(find_roots(dag, {"feed-b": DOWN, "rail-b": DOWN}), ["feed-b"])


# ---------------------------------------------------------------- properties

SEEDS = range(40)
WORSENING = [
    [UP, DOWN],
    [UP, UNKNOWN, DOWN],
]
RANK = {HEALTHY: 0, DEGRADED: 1, UNKNOWN: 2, IMPACTED: 3}


def random_dag(rng, size=None):
    size = size or rng.randint(3, 12)
    nodes = []
    for i in range(size):
        node = {"id": f"n{i}"}
        candidates = [f"n{j}" for j in range(i)]
        parents = rng.sample(candidates, rng.randint(0, min(3, len(candidates)))) if candidates else []
        if parents:
            node["depends_on"] = parents
            node["propagation_delay"] = rng.choice([0, 0, 15, 60])
            gate = rng.choice(["ALL", "ANY", "K_OF_N"])
            node["gate"] = gate
            if gate == "K_OF_N":
                node["k"] = rng.randint(1, len(parents))
        nodes.append(node)
    return dagmod.load_topology({"nodes": nodes})


def random_obs(rng, dag):
    choices = [UP, UP, UP, NONE, DOWN, UNKNOWN]
    return {nid: rng.choice(choices) for nid in dag.nodes}


def severity(verdict):
    return max(RANK[label] for label in verdict.labels)


class PropertyTests(unittest.TestCase):
    def test_monotone_when_a_source_gets_worse(self):
        """(a) Parent worse -> no child better, with obs(v) = NONE off the sources.

        Non-sources must be NONE: an UP observation under an IMPACTED parent
        legitimately turns into HEALTHY + topology_mismatch.
        """
        for seed in SEEDS:
            rng = random.Random(seed)
            dag = random_dag(rng)
            sources = [nid for nid in dag.order if not dag.parents(nid)]
            base = {nid: NONE for nid in dag.nodes}
            for nid in sources:
                base[nid] = rng.choice([UP, UP, UNKNOWN, DOWN])
            target = rng.choice(sources)
            for steps in WORSENING:
                previous = None
                for state in steps:
                    obs = dict(base, **{target: state})
                    current = evaluate(dag, obs)
                    if previous is not None:
                        for nid in dag.nodes:
                            with self.subTest(seed=seed, node=nid, state=state):
                                before, after = previous[nid], current[nid]
                                self.assertGreaterEqual(severity(after), severity(before))
                    previous = current

    def test_a_root_is_never_its_own_victim(self):
        """(b) v != r in every (r, v, level) triple."""
        for seed in SEEDS:
            rng = random.Random(seed)
            dag = random_dag(rng)
            result = attribute(dag, random_obs(rng, dag))
            for root, node, _ in result.triples():
                self.assertNotEqual(root, node, f"seed {seed}")

    def test_every_symptom_has_a_root(self):
        """(c) Every problem pair of a non-root node is attributed to some root."""
        for seed in SEEDS:
            rng = random.Random(seed)
            dag = random_dag(rng)
            result = attribute(dag, random_obs(rng, dag))
            attributed = {(node, level) for _, node, level in result.triples()}
            for nid, verdict in result.verdicts.items():
                if nid in result.roots:
                    continue
                for level in verdict.problems:
                    with self.subTest(seed=seed, node=nid, level=level):
                        self.assertIn((nid, level), attributed)


class SimulatedNodeTests(unittest.TestCase):
    """CLN-06: nodes fed by a simulator carry simulated: true through the DAG JSON."""

    TOPOLOGY = {"nodes": [
        {"id": "feed-a", "kind": "power", "simulated": True},
        {"id": "rail-a", "kind": "power", "depends_on": ["feed-a"], "simulated": "true"},
        {"id": "workload-vm2", "kind": "vm"},
    ]}

    def test_load_topology_reads_simulated_and_to_json_keeps_it(self):
        dag = dagmod.load_topology(self.TOPOLOGY)
        self.assertTrue(dag.nodes["feed-a"].simulated)
        self.assertTrue(dag.nodes["rail-a"].simulated, "the inventory YAML subset gives the text 'true'")
        self.assertFalse(dag.nodes["workload-vm2"].simulated)
        nodes = {n["id"]: n for n in dag.to_json()["nodes"]}
        self.assertIs(nodes["feed-a"]["simulated"], True)
        self.assertNotIn("simulated", nodes["workload-vm2"])
        again = dagmod.load_json(dag.to_json())
        self.assertEqual(again.version, dag.version)
        self.assertTrue(again.nodes["rail-a"].simulated)

    def test_real_topology_keeps_its_dag_version(self):
        real = {"nodes": [{"id": "workload-vm2", "kind": "vm"}]}
        explicit = {"nodes": [{"id": "workload-vm2", "kind": "vm", "simulated": False}]}
        self.assertEqual(dagmod.load_topology(real).version, dagmod.load_topology(explicit).version)

    def test_simulated_must_be_a_boolean(self):
        with self.assertRaises(dagmod.DagError):
            dagmod.load_topology({"nodes": [{"id": "feed-a", "simulated": "maybe"}]})


if __name__ == "__main__":
    unittest.main()
