"""Stage 2 of the Engine Pipeline: Stateful DAG Correlation, Raw-Evidence Fusion & Recovery Hold.

Separates stateful operational correlation rules (E1 raw-metric evidence verification, E3 precursor
attachment, ENG-01/05 anomaly chain folding, ENG-07 recovery hold, and L60 flap folding) from
the thin Engine pipeline orchestrator.
"""

from __future__ import annotations

import logging

from core import evidence
from core.clock import format_time, parse_time
from core.correlator import DOWN, UNKNOWN, UP, attribute
from core.models import (
    ANOMALY,
    ANOMALY_PREFIX,
    ANOMALY_REOPEN_WINDOW,
    BYPASS_ALERTS,
    OUT_OF_BAND_PATHS,
    PRECURSOR_MAX_GAP,
    PRECURSOR_MIN_LEAD,
    PRECURSOR_WINDOW,
    STATE_LABEL,
    IncidentView,
    _alert_name,
    _max_severity,
    episode_key,
)
from core.watermark import descendants
from storage import store

log = logging.getLogger("webhook")


class CorrelationMixin:
    """Stateful DAG correlation stage mixed into ``Engine``."""

    def _ensure_dag(self, conn) -> None:
        if not self._dag_saved:
            store.save_dag_snapshot(conn, self.dag.to_json(), self._now_text())
            self._dag_saved = True

    @staticmethod
    def _is_anomaly(ep: dict) -> bool:
        return str(ep["labels"].get(STATE_LABEL, "")).lower() == ANOMALY

    @staticmethod
    def _anomaly_place(ep: dict) -> str:
        """Where an anomaly that maps to no DAG node happened, for its card."""
        labels = ep["labels"]
        return (labels.get("service") or labels.get("host") or labels.get("instance")
                or labels.get("alertname") or "unknown")

    def _anomaly_scope(self, root: str, affected: set) -> set:
        """Nodes whose anomalies belong with the incident of ``root``."""
        return {root} | affected | descendants(self.dag, root)

    def _precursors(self, conn, root: str, t0_text) -> list:
        """L34 · E3: anomalies on ``root`` or its ancestors that began before the outage."""
        if not t0_text or root not in self.dag.nodes:
            return []
        t0 = parse_time(t0_text)
        branch = {root} | set(self.dag.ancestors(root))
        found = []
        for ep in store.episodes_started_between(conn, format_time(t0 - PRECURSOR_WINDOW),
                                                 format_time(t0 - PRECURSOR_MIN_LEAD)):
            if not self._is_anomaly(ep) or self.node_of(ep["labels"]) not in branch:
                continue
            if ep["ends_at"] and ep["status"] == "resolved" and parse_time(ep["ends_at"]) < t0 - PRECURSOR_MAX_GAP:
                continue
            name = f"{ep['alertname']}@{self.node_of(ep['labels'])}"
            if all(not p.startswith(name + " ") for p in found):
                found.append(f"{name} {ep['starts_at']}")
        return found

    def _observe(self, episodes: list, *, channel_down: bool = False, every_path: bool = False):
        states = []
        for ep in episodes:
            if ep.get("forced_unknown") or ep["fingerprint"] in self._unknown:
                states.append(UNKNOWN)
                continue
            if channel_down:
                path = str(ep["labels"].get("path") or "").strip().lower()
                if every_path or path not in OUT_OF_BAND_PATHS:
                    states.append(UNKNOWN)
                    continue
            raw = str(ep["labels"].get(STATE_LABEL, "down")).lower()
            states.append(UNKNOWN if raw == "unknown" else DOWN)
        return DOWN if DOWN in states else UNKNOWN

    def _evidence_snapshot(self, conn, now: float, fresh: bool = False):
        """Latest stored snapshot; take a new one when older than 20 s or on unjudged blind alerts."""
        latest = store.latest_evidence_snapshot(conn, now)
        if self.evidence_probe is not None and (latest is None or fresh or now - latest.taken_at > 20.0):
            try:
                snap = self.evidence_probe.take(now)
            except Exception as exc:
                log.warning("không lấy được ảnh bằng chứng từ Prometheus: %s", type(exc).__name__)
                return latest
            store.insert_evidence_snapshot(conn, snap)
            return snap
        return latest

    def _apply_evidence(self, conn, now: float, obs: dict, by_node: dict, anomalies: dict) -> None:
        """L32 · E1: re-judge nodes whose firing alerts are all blind (evidence.BLIND_ALERTS)."""
        self._evidence_notes = {}
        self._seen_alive = set()
        self._seen_dead = set()
        blind = sorted(n for n, eps in by_node.items()
                       if eps and all(evidence.is_blind(ep["labels"]) for ep in eps))
        if not blind:
            return
        blind_ids = {ep["id"] for n in blind for ep in by_node[n]}
        snap = self._evidence_snapshot(conn, now, fresh=bool(blind_ids - self._judged_blind))
        self._judged_blind = blind_ids
        if not evidence.fresh(snap, now):
            return
        for node in blind:
            verdict = evidence.decide(self.dag, self.node_of, node, snap)
            if verdict.kind == evidence.UNDECIDED:
                for anc in self.dag.order:
                    if anc in self.dag.ancestors(node):
                        up_there = evidence.decide(self.dag, self.node_of, anc, snap)
                        if up_there.kind == evidence.ALL_DEAD:
                            verdict = up_there
                            break
            if verdict.kind == evidence.CHANNEL_DOWN:
                if obs.get(verdict.observer) in (None, UP):
                    obs[verdict.observer] = DOWN
                self._evidence_notes.setdefault(verdict.observer, verdict.note)
            elif verdict.kind == evidence.ALIVE:
                own_card = {
                    inc["id"] for inc in store.open_incidents(conn)
                    if inc["root_cause"] == ANOMALY_PREFIX + node}
                if any(set(store.open_incidents_of_episode(conn, ep["id"])) - own_card
                       for ep in by_node[node]):
                    continue
                if all(self._tail_of_closed(conn, ep, now) for ep in by_node[node]):
                    by_node.pop(node)
                    obs.pop(node, None)
                    self._seen_alive.add(node)
                    continue
                anomalies.setdefault(node, []).extend(by_node.pop(node))
                obs.pop(node, None)
                self._seen_alive.add(node)
                self._evidence_notes.setdefault(ANOMALY_PREFIX + node, verdict.note)
            elif verdict.kind == evidence.ALL_DEAD:
                target = node
                for anc in self.dag.order:
                    if anc in self.dag.ancestors(node) and obs.get(anc) in (None, UP) and \
                            evidence.decide(self.dag, self.node_of, anc, snap).kind == evidence.ALL_DEAD:
                        target = anc
                        break
                obs[target] = DOWN
                self._seen_dead.add(target)
                if target != node:
                    obs[node] = DOWN
                self._evidence_notes.setdefault(target, verdict.note if target == node else
                                                evidence.decide(self.dag, self.node_of, target, snap).note)

    @property
    def _observers(self) -> set:
        return {source for source, _ in self.dag.observations}

    def _tail_of_closed(self, conn, ep, now) -> bool:
        """L61: ``ep`` belonged to a non-anomaly incident closed less than RECOVERY_HOLD ago."""
        for inc_id in store.incidents_of_episode(conn, ep["id"]):
            inc = store.get_incident(conn, inc_id)
            if (inc and inc["status"] == "resolved" and inc["resolved_at"]
                    and not inc["root_cause"].startswith(ANOMALY_PREFIX)
                    and now - parse_time(inc["resolved_at"]) < self.recovery_hold):
                return True
        return False

    def _flapping_anomaly(self, conn, root, eps, now, stamp, claimed) -> dict | None:
        """L60: reopen an anomaly card on ``root`` closed within ANOMALY_REOPEN_WINDOW."""
        cand = store.recently_resolved_incident(conn, root, format_time(now - ANOMALY_REOPEN_WINDOW))
        if cand is None or cand["id"] in claimed or cand["dag_version"] != self.dag.version:
            return None
        held = {e["alertname"] for e in store.linked_episodes(conn, cand["id"])}
        if not held & {ep["alertname"] for ep in eps}:
            return None
        store.reopen_incident(conn, cand["id"], stamp)
        self._flaps[cand["id"]] = self._flaps.get(cand["id"], 0) + 1
        log.info("bất thường #%s: %s quay lại sau khi đóng, mở lại thẻ cũ (lần %s), không reo",
                 cand["id"], root, self._flaps[cand["id"]])
        return store.get_incident(conn, cand["id"])

    def _correlate(self, conn, now):
        self._ensure_dag(conn)
        stamp = format_time(now)
        episodes = [ep for ep in store.firing_episodes(conn) if ep["alertname"] not in BYPASS_ALERTS]
        firing_ids = {ep["id"] for ep in episodes}
        firing_by_id = {ep["id"]: ep for ep in episodes}
        residual = store.residual_episode_ids(conn)
        suppressed = {ep["id"] for ep in episodes if ep["id"] in residual and self._is_anomaly(ep)}
        self.metrics.inc_residual_suppressed(len(suppressed - self._residual_seen))
        self._residual_seen = suppressed
        episodes = [ep for ep in episodes if ep["id"] not in suppressed]
        by_node: dict[str, list] = {}
        standalone = []
        anomalies: dict[str, list] = {}
        for ep in episodes:
            node = self.node_of(ep["labels"])
            if self._is_anomaly(ep):
                anomalies.setdefault(node or self._anomaly_place(ep), []).append(ep)
            else:
                (by_node.setdefault(node, []) if node else standalone).append(ep)

        obs = {node: self._observe(eps) for node, eps in by_node.items()}
        self._apply_evidence(conn, now, obs, by_node, anomalies)
        rank = {n: i for i, n in enumerate(self.dag.order)}
        blind_from: dict[str, str] = {}
        for src, child in sorted(self.dag.observations, key=lambda p: (rank.get(p[0], 0), p[1])):
            top = src if obs.get(src) == DOWN else blind_from.get(src)
            if top is None:
                continue
            blind_from.setdefault(child, top)
            if child in by_node:
                obs[child] = self._observe(by_node[child], channel_down=True,
                                           every_path=evidence.is_uplink(self.dag, top))
        self._blind_from = blind_from
        self._obs = obs
        open_incs = {inc["id"]: inc for inc in store.open_incidents(conn)}
        attribution = attribute(self.dag, obs)
        raw_roots = list(attribution.roots)
        raw_root_set = set(raw_roots)
        observer_folded_into: dict[str, str] = {}
        for r in raw_roots:
            if r in blind_from and blind_from[r] in raw_root_set:
                continue
            if r in self._observers and obs.get(r) == UNKNOWN:
                watched_roots = sorted(child for src, child in self.dag.observations
                                       if src == r and child in raw_root_set)
                if watched_roots:
                    observer_folded_into[r] = watched_roots[0]
        blinded_into: dict[str, str] = {}
        for src, child in self.dag.observations:
            if (src in raw_root_set and obs.get(src) == DOWN
                    and child in raw_root_set and obs.get(child) == UNKNOWN):
                blinded_into.setdefault(child, src)
        for child, top in blind_from.items():
            if child in raw_root_set and obs.get(child) == UNKNOWN and top in raw_root_set:
                blinded_into.setdefault(child, top)
        roots = [r for r in raw_roots if r not in observer_folded_into and r not in blinded_into]
        root_set = set(roots)
        for src, child in self.dag.observations:
            if obs.get(src) != DOWN or obs.get(child) == DOWN:
                continue
            for node in sorted(descendants(self.dag, child)):
                if (node not in root_set and obs.get(node) == DOWN
                        and not any(obs.get(a) == DOWN for a in self.dag.ancestors(node))):
                    roots.append(node)
                    root_set.add(node)

        by_root = {inc["root_cause"]: inc for inc in open_incs.values()}
        views: dict[int, IncidentView] = {}
        created: set[int] = set()
        claimed: set[int] = set()

        self._grace = {ep_id: until for ep_id, until in self._grace.items() if until > now}
        for inc in open_incs.values():
            if inc["root_cause"].startswith(ANOMALY_PREFIX):
                continue
            if inc["root_cause"] in obs and obs[inc["root_cause"]] != UP:
                continue
            until = (parse_time(inc["recovering_since"]) + self.recovery_grace
                     if inc.get("recovering_since") else now + self.recovery_grace)
            if until <= now:
                continue
            for ep_id, role in store.episodes_of_incident(conn, inc["id"]):
                if role == "symptom":
                    self._grace.setdefault(ep_id, until)

        def waiting_out_grace(key, eps) -> bool:
            return key not in by_root and bool(eps) and all(
                self._grace.get(ep["id"], 0.0) > now for ep in eps)

        waiting = {root for root in roots if waiting_out_grace(root, by_node.get(root, []))}

        def scope_of(inc) -> set:
            radius = inc["blast_radius"] or {}
            nodes = {n for v in radius.values() if isinstance(v, list) for n in v}
            return self._anomaly_scope(inc["root_cause"], nodes)

        names_cache: dict[int, set] = {}

        def takes(inc, node, ep) -> bool:
            if node != inc["root_cause"]:
                return node in scope_of(inc)
            if node in self._seen_alive:
                return False
            if inc["id"] not in names_cache:
                names_cache[inc["id"]] = {e["alertname"] for e in store.linked_episodes(conn, inc["id"])}
            return ep["alertname"] in names_cache[inc["id"]]

        recovering = {i: inc for i, inc in open_incs.items()
                      if inc["root_cause"] not in root_set and inc["root_cause"] in self.dag.nodes
                      and obs.get(inc["root_cause"], UP) == UP
                      and (inc.get("recovering_since") or inc["root_locked_at"] is not None)}
        recovery_mark = {i: (parse_time(inc["recovering_since"]) if inc.get("recovering_since") else now)
                         for i, inc in recovering.items()}
        reopenable = {inc["id"]: inc for inc in store.recently_recovered_incidents(
                          conn, format_time(now - self.recovery_hold))
                      if inc["dag_version"] == self.dag.version and inc["root_cause"] in self.dag.nodes
                      and inc["root_cause"] not in root_set}
        recovery_eps: dict[int, list] = {}
        if recovering or reopenable:
            owner_of: dict[int, int] = {}
            for inc_id in open_incs:
                for ep_id, _ in store.episodes_of_incident(conn, inc_id):
                    owner_of.setdefault(ep_id, inc_id)
            live_scope = set()
            for root in roots:
                if root not in waiting:
                    live_scope |= self._anomaly_scope(root, {n for n, _ in attribution.impact.get(root, set())})
            homes = list(recovering.values()) + list(reopenable.values())
            for node in list(anomalies):
                keep = []
                for ep in anomalies[node]:
                    owner = owner_of.get(ep["id"])
                    home = owner if owner in recovering else None
                    if owner is None and node not in live_scope:
                        started = parse_time(ep["starts_at"])
                        home = next((inc["id"] for inc in homes if takes(inc, node, ep)
                                     and started >= recovery_mark.get(inc["id"], parse_time(inc["recovering_since"] or stamp))
                                     - self.anomaly_chain_skew),
                                    None)
                    (keep if home is None else recovery_eps.setdefault(home, [])).append(ep)
                if keep:
                    anomalies[node] = keep
                else:
                    del anomalies[node]
            for inc_id in sorted(recovery_eps):
                if inc_id in reopenable:
                    store.reopen_incident(conn, inc_id, stamp)
                    log.info("sự cố #%s: mở lại trong thời gian giữ hồi phục để nhận hệ quả mới", inc_id)
                    root = open_incs.get(inc_id, {}).get("root_cause") or store.get_incident(conn, inc_id)["root_cause"]
                    on_root = sorted({f"{ep['alertname']}@{root}" for ep in recovery_eps[inc_id]
                                      if self.node_of(ep["labels"]) == root})
                    if on_root:
                        self._reopened[inc_id] = on_root
                    open_incs[inc_id] = store.get_incident(conn, inc_id)

        def root_t0(root) -> float | None:
            eps_root = by_node.get(root, [])
            if eps_root:
                return min(parse_time(ep["starts_at"]) for ep in eps_root)
            inc = by_root.get(root)
            return parse_time(inc["t0"]) if inc else None

        open_owner: dict[int, int] = {}
        links_at_start: dict[int, set] = {}
        for inc in open_incs.values():
            links_at_start[inc["id"]] = {ep_id for ep_id, _ in store.episodes_of_incident(conn, inc["id"])}
            for ep_id in links_at_start[inc["id"]]:
                open_owner.setdefault(ep_id, inc["id"])

        anomaly_home: dict[str, str] = {}
        home_eps: dict[str, list] = {}
        rem_anomalies: dict[str, list] = {}
        for node in sorted(anomalies):
            home = None
            for root in roots:
                if root in waiting:
                    continue
                affected = {n for n, _ in attribution.impact.get(root, set())}
                if node in self._anomaly_scope(root, affected):
                    home = root
                    break
            if home is None:
                rem_anomalies[node] = anomalies[node]
                continue
            t_home = root_t0(home)
            home_inc = by_root.get(home)
            has_card = ANOMALY_PREFIX + node in by_root
            to_home, stay = [], []
            for ep in anomalies[node]:
                owner = open_owner.get(ep["id"])
                new = t_home is None or parse_time(ep["starts_at"]) >= t_home - self.anomaly_chain_skew
                if new or (home_inc is not None and owner == home_inc["id"]):
                    to_home.append(ep)
                elif owner is None and not has_card:
                    to_home.append(ep)
                else:
                    stay.append(ep)
            if to_home:
                anomaly_home[node] = home
                home_eps[node] = to_home
            if stay:
                rem_anomalies[node] = stay

        anomaly_parent: dict[str, str] = {}
        anom_t0 = {
            n: min(parse_time(ep["starts_at"]) for ep in eps)
            for n, eps in rem_anomalies.items()
        }
        for node in self.dag.order:
            if node not in rem_anomalies:
                continue
            t_child = anom_t0[node]
            candidates = []
            for anc in self.dag.ancestors(node):
                if anc not in rem_anomalies:
                    continue
                t_anc = anom_t0[anc]
                dt = t_child - t_anc
                if 0.0 < dt <= self.anomaly_chain_window:
                    candidates.append((t_anc, anc))
                elif -self.anomaly_chain_skew <= dt <= 0.0:
                    child_inc = by_root.get(ANOMALY_PREFIX + node)
                    if child_inc is None or (
                        child_inc["root_locked_at"] is None
                        and (ANOMALY_PREFIX + anc) not in by_root
                    ):
                        candidates.append((t_anc, anc))
            if candidates:
                _, best_anc = min(candidates)
                anomaly_parent[node] = anomaly_parent.get(best_anc, best_anc)

        def build(inc_id, root, node, eps_root, symptoms, radius, t0):
            inc = store.get_incident(conn, inc_id)
            linked = list(eps_root) + list(symptoms)
            unknown_nodes = set((radius or {}).get("unknown", []))
            counted = [ep for ep in linked if self.node_of(ep["labels"]) not in unknown_nodes]
            if not counted and not eps_root and root in self._evidence_notes:
                severity = "warning"
            else:
                severity = _max_severity([ep.get("severity") for ep in counted or linked])
            if root in self._seen_dead:
                severity = "critical"
            if root.startswith(ANOMALY_PREFIX) and root[len(ANOMALY_PREFIX):] in self._seen_alive:
                severity = "warning"
            store.update_incident(conn, inc_id, updated_at=stamp,
                                  blast_radius_json=radius, severity=severity)
            for ep, role in [(ep, "root") for ep in eps_root] + [(ep, "symptom") for ep in symptoms]:
                for other in store.open_incidents_of_episode(conn, ep["id"]):
                    if other != inc_id:
                        store.unlink_episode(conn, other, ep["id"])
                store.link_episode(conn, inc_id, ep["id"], role, stamp)
            view = IncidentView(
                incident_id=inc_id, root_cause=root, root_node=node, t0=inc["t0"],
                severity=severity, blast_radius=radius,
                alerts=sorted({_alert_name(ep) for ep in linked}),
                keys=[episode_key(ep["fingerprint"], ep["starts_at"]) for ep in linked],
                episode_ids=[ep["id"] for ep in linked],
                root_locked=inc["root_locked_at"] is not None,
                impact_locked=inc["impact_locked_at"] is not None,
                stabilized_by_timeout=inc["stabilized_by_timeout"],
                dag_version=inc["dag_version"],
                acked_at=inc.get("acked_at"),
                acked_by=inc.get("acked_by"),
                op_closed_at=inc.get("op_closed_at"),
                op_closed_by=inc.get("op_closed_by"),
                op_note=inc.get("op_note"),
            )
            view.evidence_note = self._evidence_notes.get(root, "")
            if root == node:
                view.precursors = self._precursors(conn, root, inc["t0"])
            views[inc_id] = view
            claimed.add(inc_id)
            return view

        for root in roots:
            if root in waiting:
                log.info("%s: triệu chứng của gốc vừa khôi phục, chờ ân hạn %.0fs trước khi mở sự cố riêng",
                         root, max(self._grace[ep["id"]] for ep in by_node[root]) - now)
                continue
            impact = attribution.incident(root)
            radius = {k: v for k, v in impact.items() if k != "root_cause"}
            if obs.get(root) == UNKNOWN:
                radius["unknown"] = sorted(set(radius.get("unknown", [])) | {root})
            blinded = {child for child, src in blinded_into.items() if src == root}
            blinded |= {n for n, top in blind_from.items() if top == root and obs.get(n) == UNKNOWN}
            if blinded:
                radius["unknown"] = sorted(set(radius.get("unknown", [])) | blinded)
            affected = {n for n, _ in attribution.impact.get(root, set())}
            watched = {child for src, child in self.dag.observations if src == root}
            watched |= {n for n, top in blind_from.items() if top == root}
            watched_symptoms = watched - root_set
            folded_observers = {obs_node for obs_node, target in observer_folded_into.items() if target == root}
            eps_root = by_node.get(root, [])
            symptoms = [ep for n in sorted(affected | watched_symptoms | folded_observers)
                        for ep in by_node.get(n, [])]
            symptoms += [ep for n in sorted(home_eps) if anomaly_home[n] == root
                         for ep in home_eps[n]]
            t0 = format_time(min((parse_time(ep["starts_at"]) for ep in eps_root or symptoms),
                                 default=now))
            relocated_from = None
            inc = by_root.get(root)
            if inc is None:
                below = affected | descendants(self.dag, root) | watched | folded_observers
                for cand in sorted(open_incs.values(), key=lambda i: i["id"]):
                    own_anomaly = (cand["root_cause"] == ANOMALY_PREFIX + root
                                   and all(ep["alertname"] in evidence.BLIND_ALERTS
                                           for ep in store.linked_episodes(conn, cand["id"])))
                    if (cand["id"] in claimed or cand["root_cause"] in root_set
                            or (cand["root_cause"] not in below and not own_anomaly)
                            or (cand["root_locked_at"] is not None and not own_anomaly)):
                        continue
                    if store.relocate_root(conn, cand["id"], root, t0, stamp,
                                           allow_locked=own_anomaly):
                        log.info("sự cố #%s: dời gốc %s -> %s (chưa chốt root_locked_at)",
                                 cand["id"], cand["root_cause"], root)
                        relocated_from = cand["root_cause"]
                        self._clocks.pop(cand["id"], None)
                        inc = cand
                        break
            if inc is not None and inc.get("recovering_since"):
                store.clear_recovering(conn, inc["id"], stamp)
                log.info("sự cố #%s: gốc %s lỗi lại trong lúc hồi phục", inc["id"], root)
            if inc is None:
                inc_id = store.open_incident(conn, root, self.dag.version, t0, stamp)
                created.add(inc_id)
            else:
                inc_id = inc["id"]
            view = build(inc_id, root, root, eps_root, symptoms, radius, t0)
            view.created = inc_id in created
            view.relocated_from = relocated_from

        for node in sorted(rem_anomalies):
            if node in anomaly_parent:
                continue
            root = ANOMALY_PREFIX + node
            eps = rem_anomalies[node]
            if waiting_out_grace(root, eps):
                continue
            chained_symptoms = [
                ep
                for child, parent in sorted(anomaly_parent.items())
                if parent == node
                for ep in rem_anomalies[child]
            ]
            t0 = format_time(min(parse_time(ep["starts_at"]) for ep in eps))
            inc = by_root.get(root)
            relocated_from = None
            if inc is None:
                for child in sorted(c for c, p in anomaly_parent.items() if p == node):
                    cand = by_root.get(ANOMALY_PREFIX + child)
                    if (cand is None or cand["id"] in claimed
                            or cand["root_locked_at"] is not None):
                        continue
                    if store.relocate_root(conn, cand["id"], root, t0, stamp):
                        log.info("sự cố #%s: dời gốc anomaly %s -> %s (con sớm hơn cha)",
                                 cand["id"], cand["root_cause"], root)
                        relocated_from = cand["root_cause"]
                        self._clocks.pop(cand["id"], None)
                        inc = cand
                        break
            if inc is None:
                inc = self._flapping_anomaly(conn, root, eps, now, stamp, claimed)
            if inc is None:
                inc_id = store.open_incident(conn, root, self.dag.version, t0, stamp)
                created.add(inc_id)
            else:
                inc_id = inc["id"]
            view = build(inc_id, root, None, eps, chained_symptoms, {}, t0)
            view.created = inc_id in created
            view.relocated_from = relocated_from

        for ep in standalone:
            root = f"alert:{ep['fingerprint']}"
            inc = by_root.get(root)
            if inc is None:
                inc_id = store.open_incident(conn, root, self.dag.version, ep["starts_at"], stamp)
                created.add(inc_id)
            else:
                inc_id = inc["id"]
            view = build(inc_id, root, None, [ep], [], {}, ep["starts_at"])
            view.created = inc_id in created

        for inc in open_incs.values():
            if inc["id"] in claimed:
                continue
            root = inc["root_cause"]
            still_abnormal = root in obs and obs[root] != UP
            owner = next((v.incident_id for v in views.values()
                          if v.root_node and root in descendants(self.dag, v.root_node)), None)
            if still_abnormal and owner is None:
                continue
            if still_abnormal and inc["root_locked_at"] is not None:
                continue
            successor = None
            if not still_abnormal and inc["dag_version"] != self.dag.version:
                live = links_at_start.get(inc["id"], set()) & firing_ids
                successor = next((v for v in views.values()
                                  if v.incident_id != inc["id"] and v.status == "open"
                                  and live & set(v.episode_ids)), None)
            since = inc.get("recovering_since")
            residual_names: list = []
            if (not still_abnormal and successor is None and root in self.dag.nodes
                    and inc["dag_version"] == self.dag.version
                    and (inc["root_locked_at"] is not None or since)):
                if not since:
                    since = stamp
                    store.mark_recovering(conn, inc["id"], since)
                    log.info("sự cố #%s: gốc %s đã ổn, chuyển sang hồi phục", inc["id"], root)
                for ep in recovery_eps.get(inc["id"], []):
                    for other in store.open_incidents_of_episode(conn, ep["id"]):
                        if other != inc["id"]:
                            store.unlink_episode(conn, other, ep["id"])
                    store.link_episode(conn, inc["id"], ep["id"], "symptom", stamp)
                live_eps = [firing_by_id[eid] for eid, _ in store.episodes_of_incident(conn, inc["id"])
                            if eid in firing_by_id]
                consequences = sorted({_alert_name(ep) for ep in live_eps})
                expired = now - parse_time(since) >= self.recovery_hold
                if live_eps and not expired:
                    views[inc["id"]] = IncidentView(
                        incident_id=inc["id"], root_cause=root, root_node=root, t0=inc["t0"],
                        severity=inc["severity"] or "warning", blast_radius=inc["blast_radius"] or {},
                        alerts=sorted({_alert_name(ep) for ep in store.linked_episodes(conn, inc["id"])}),
                        keys=[episode_key(ep["fingerprint"], ep["starts_at"]) for ep in live_eps],
                        episode_ids=[ep["id"] for ep in live_eps],
                        root_locked=inc["root_locked_at"] is not None,
                        impact_locked=inc["impact_locked_at"] is not None,
                        stabilized_by_timeout=inc["stabilized_by_timeout"],
                        dag_version=inc["dag_version"],
                        recovering_since=since, consequences=consequences,
                        precursors=self._precursors(conn, root, inc["t0"]),
                        acked_at=inc.get("acked_at"),
                        acked_by=inc.get("acked_by"),
                        op_closed_at=inc.get("op_closed_at"),
                        op_closed_by=inc.get("op_closed_by"),
                        op_note=inc.get("op_note"),
                    )
                    claimed.add(inc["id"])
                    continue
                residual_names = consequences if expired else []
                if residual_names:
                    log.info("sự cố #%s: hết thời gian giữ hồi phục, hệ quả còn tự hết: %s",
                             inc["id"], ", ".join(residual_names))
            else:
                since = None
            store.resolve_incident(conn, inc["id"], stamp)
            self._clocks.pop(inc["id"], None)
            linked = store.linked_episodes(conn, inc["id"])
            close_note = next(
                (ep.get("annotations", {}).get("close_note")
                 for ep in linked if (ep.get("annotations") or {}).get("close_note")),
                None,
            )
            view = IncidentView(
                incident_id=inc["id"], root_cause=root,
                root_node=root if root in self.dag.nodes else None, t0=inc["t0"],
                status="resolved", severity=inc["severity"] or "warning",
                blast_radius=inc["blast_radius"] or {},
                alerts=sorted({_alert_name(ep) for ep in linked}),
                root_locked=inc["root_locked_at"] is not None,
                impact_locked=inc["impact_locked_at"] is not None,
                stabilized_by_timeout=inc["stabilized_by_timeout"],
                dag_version=inc["dag_version"],
                merged_into=owner if still_abnormal else None,
                superseded_by=successor.incident_id if successor else None,
                superseded_root=successor.root_cause if successor else "",
                recovering_since=since, residual=residual_names, closed_at=stamp,
                close_note=close_note,
                precursors=[] if still_abnormal else self._precursors(conn, root, inc["t0"]),
                acked_at=inc.get("acked_at"),
                acked_by=inc.get("acked_by"),
                op_closed_at=inc.get("op_closed_at"),
                op_closed_by=inc.get("op_closed_by"),
                op_note=inc.get("op_note"),
                show_noc_warning=bool(getattr(self.notifier.telegram, "supports_markup", False)
                                      and getattr(self.notifier.telegram, "real", False)),
            )
            views[inc["id"]] = view
        simulated = tuple(sorted(nid for nid, node in self.dag.nodes.items() if node.simulated))
        for view in views.values():
            view.simulated = simulated
        self.metrics.set_recovering(sum(1 for v in views.values()
                                        if v.status == "open" and v.recovering_since))
        unacked_cnt, awaiting_cnt = store.noc_backlog_counts(conn)
        self.metrics.set_noc_backlog(unacked_cnt, awaiting_cnt)
        return list(views.values()), created
