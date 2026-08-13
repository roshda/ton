import copy
import json
import unittest

from metrics.grafana.dashgen import (
    ton_actors,
    ton_blockchain,
    ton_network,
    ton_overview,
)
from metrics.grafana.dashgen.lib import FLEET_SPREAD_STYLES, fleet_spread
from metrics.grafana.dashgen.lib.core import validate_dashboard

BOARDS = (ton_actors, ton_blockchain, ton_network, ton_overview)

BLOCKCHAIN_GLANCE_PANELS = {
    60: "Collation summary (5m) — ${chain:text}",
    61: "Validation summary (5m) — ${chain:text}",
    62: "Collate time stats — mean per block — ${chain:text}",
    63: "Collate CPU stats — mean per block — ${chain:text}",
    64: "Slot timeline — zero is slot start — ${chain:text}",
}
BLOCKCHAIN_LEGACY_ROWS = (100, 104, 101, 102, 106, 105, 103)


def panels(dashboard):
    pending = list(dashboard["panels"])
    while pending:
        item = pending.pop()
        yield item
        pending.extend(item.get("panels", []))


def expressions(panel):
    return " ".join(query["expr"] for query in panel.get("targets", []))


def legends(panel):
    return [query.get("legendFormat", "") for query in panel.get("targets", [])]


class DashboardGenerationTest(unittest.TestCase):
    def test_blockchain_default_view_is_five_operator_panels(self):
        dashboard = ton_blockchain.build()
        visible = [panel for panel in dashboard["panels"] if panel["type"] != "row"]
        rows = [panel for panel in dashboard["panels"] if panel["type"] == "row"]

        self.assertLessEqual(len(visible), 5)
        self.assertEqual(
            [(panel["id"], panel["title"]) for panel in visible],
            list(BLOCKCHAIN_GLANCE_PANELS.items()),
        )
        self.assertEqual(rows[0]["id"], 107)
        self.assertEqual(rows[0]["title"], "Block production at a glance")
        self.assertFalse(rows[0]["collapsed"])
        self.assertEqual([row["id"] for row in rows[1:]], list(BLOCKCHAIN_LEGACY_ROWS))
        self.assertTrue(all(row["collapsed"] for row in rows[1:]))

    def test_blockchain_collapsed_diagnostics_open_directly_below_their_row(self):
        dashboard = ton_blockchain.build()
        rows = {panel["id"]: panel for panel in dashboard["panels"]
                if panel["type"] == "row"}

        for row_id in BLOCKCHAIN_LEGACY_ROWS:
            with self.subTest(row=row_id):
                item = rows[row_id]
                self.assertTrue(item["collapsed"])
                self.assertTrue(item["panels"])
                self.assertEqual(
                    item["panels"][0]["gridPos"]["y"],
                    item["gridPos"]["y"] + 1,
                )

    def test_blockchain_glance_summaries_are_compact_event_distributions(self):
        built = {panel["id"]: panel for panel in panels(ton_blockchain.build())}

        for panel_id, operation in ((60, "collate"), (61, "validate")):
            with self.subTest(panel=panel_id):
                panel = built[panel_id]
                query_text = expressions(panel)
                self.assertEqual(panel["type"], "table")
                self.assertLessEqual(panel["gridPos"]["h"], 8)
                self.assertEqual(len(panel["targets"]), 3)
                self.assertTrue(all(query["instant"] and query.get("format") == "table"
                                    for query in panel["targets"]))
                self.assertIn(f'operation="{operation}"', query_text)
                self.assertIn('result="ok"', query_text)
                self.assertIn('clock=~"elapsed|real|cpu"', query_text)
                self.assertIn("histogram_quantile(0.5", query_text)
                self.assertIn("histogram_quantile(0.95", query_text)
                self.assertIn("ton_block_processing_duration_recent_max_seconds", query_text)
                self.assertIn("topk by (clock) (1", query_text)
                self.assertIn("job, instance", query_text)
                self.assertIn('job=~"$job"', query_text)
                self.assertNotIn("$instance", query_text)
                self.assertEqual(
                    list(panel["transformations"][-1]["options"]["indexByName"]),
                    ["clock", "Value #A", "Value #B", "Value #C", "instance"],
                )

    def test_blockchain_glance_stacks_are_additive_outer_collation_work(self):
        built = {panel["id"]: panel for panel in panels(ton_blockchain.build())}
        forbidden_nested_phases = ("trx_tvm", "trx_storage_stat", "trx_other",
                                   "prelim_storage_stat")

        for panel_id, clock, residual in ((62, "real", "Other work"),
                                          (63, "cpu", "Other CPU")):
            with self.subTest(panel=panel_id):
                panel = built[panel_id]
                query_text = expressions(panel)
                self.assertEqual(
                    panel["fieldConfig"]["defaults"]["custom"]["stacking"]["mode"],
                    "normal",
                )
                self.assertIn('job=~"$job"', query_text)
                self.assertNotIn("$instance", query_text)
                self.assertIn('operation="collate"', query_text)
                self.assertIn(f'clock="{clock}"', query_text)
                self.assertIn('result="ok"', query_text)
                for phase in ton_blockchain.PIPELINE_ORDER:
                    self.assertIn(phase, query_text)
                for phase in forbidden_nested_phases:
                    self.assertNotIn(phase, query_text)
                self.assertIn(residual, legends(panel))

        real_panel = built[62]
        wait_queries = [query["expr"] for query in real_panel["targets"]
                        if "wait" in query.get("legendFormat", "").lower()]
        self.assertEqual(
            {legend for legend in legends(real_panel) if "wait" in legend.lower()},
            {"Wait externals", "Other wait"},
        )
        self.assertTrue(all("-1 *" in expr for expr in wait_queries))
        self.assertNotIn("wait_externals", expressions(built[63]))

    def test_blockchain_glance_timeline_is_slot_relative_and_simple(self):
        panel = next(panel for panel in panels(ton_blockchain.build()) if panel["id"] == 64)
        query_text = expressions(panel)
        legend_text = " ".join(legends(panel)).lower()

        self.assertIn("ton_consensus_collator_slot_mark_seconds", query_text)
        self.assertIn('job=~"$job"', query_text)
        self.assertNotIn("$instance", query_text)
        self.assertIn("vector(0)", query_text)
        self.assertIn("${slot_seconds:raw}", query_text)
        self.assertNotIn("recent_max", query_text)
        self.assertNotIn("p95", legend_text)
        self.assertNotIn("mean", legend_text)
        self.assertLessEqual(len(panel["targets"]), 4)

    def test_fleet_spread_is_the_complete_attributed_house_shape(self):
        spread = fleet_spread("per_node_reading")
        self.assertEqual(
            [item.name for item in spread],
            ["worst (max)", "p95", "median", "average", "best (min)"],
        )
        self.assertEqual(spread[0].inner, "per_node_reading")
        self.assertEqual(spread[1].expr, "quantile(0.95, per_node_reading)")
        self.assertEqual(spread[2].expr, "quantile(0.5, per_node_reading)")
        self.assertEqual(spread[3].expr, "avg(per_node_reading)")
        self.assertEqual(spread[4].expr, "min(per_node_reading)")
        self.assertNotIn("super-light-blue", json.dumps(FLEET_SPREAD_STYLES))

    def test_build_is_pure_and_repeatable(self):
        for module in BOARDS:
            with self.subTest(board=module.__name__):
                rows = copy.deepcopy(module.ROWS)
                variables = copy.deepcopy(module.VARIABLES)
                first = module.build()
                second = module.build()
                self.assertEqual(first, second)
                self.assertEqual(rows, module.ROWS)
                self.assertEqual(variables, module.VARIABLES)

    def test_every_board_validates_and_has_no_alerts_query(self):
        for module in BOARDS:
            with self.subTest(board=module.__name__):
                dashboard = module.build()
                validate_dashboard(dashboard)
                self.assertNotIn('ALERTS{', json.dumps(dashboard))

    def test_attribution_owner_is_anchored_to_range_end(self):
        for module in BOARDS:
            with self.subTest(board=module.__name__):
                overlays = [query for panel in panels(module.build())
                            for query in panel.get("targets", [])
                            if query["refId"].startswith("ATTR")]
                self.assertTrue(overlays)
                self.assertTrue(all("@ end()" in query["expr"] for query in overlays))

    def test_chain_truth_panels_do_not_read_instance(self):
        expected = {
            ton_overview: {16, 20, 21, 23, 25, 30},
            ton_blockchain: {1, 5, 8, 20, 21, 22, 23, 24, 26, 29, 31, 33, 35, 36,
                             37, 41, 42, 43, 55, 56},
        }
        for module, panel_ids in expected.items():
            built = {panel["id"]: panel for panel in panels(module.build())}
            for panel_id in panel_ids:
                with self.subTest(board=module.__name__, panel=panel_id):
                    self.assertNotIn(
                        "$instance",
                        " ".join(query["expr"] for query in built[panel_id]["targets"]),
                    )

    def test_block_tail_panels_use_fixed_window_and_never_stack_quantiles(self):
        built = {panel["id"]: panel for panel in panels(ton_blockchain.build())}
        for panel_id in (8, 42, 55, 56):
            with self.subTest(panel=panel_id):
                queries = [query["expr"] for query in built[panel_id]["targets"]
                           if "histogram_quantile" in query["expr"]]
                self.assertTrue(queries)
                self.assertTrue(all("[5m]" in expr for expr in queries))
                self.assertTrue(all("$__rate_interval" not in expr for expr in queries))
                self.assertEqual(
                    built[panel_id]["fieldConfig"]["defaults"]["custom"]["stacking"]["mode"],
                    "none",
                )

    def test_slot_timeline_is_collator_local_and_has_real_zero(self):
        panel = next(panel for panel in panels(ton_blockchain.build()) if panel["id"] == 41)
        expressions = " ".join(query["expr"] for query in panel["targets"])
        self.assertIn("ton_consensus_collator_slot_mark_seconds", expressions)
        self.assertNotIn("ton_consensus_collate_finish_offset_seconds", expressions)
        self.assertIn("vector(0)", expressions)
        self.assertIn("local collator", panel["description"])
        histogram_queries = [query["expr"] for query in panel["targets"]
                             if "ton_consensus_collator_slot_mark_seconds" in query["expr"]]
        self.assertTrue(histogram_queries)
        self.assertTrue(all("[5m]" in expr for expr in histogram_queries))
        self.assertIn("ton_consensus_collator_slot_mark_recent_max_seconds", expressions)
        self.assertTrue(any(query["refId"].startswith("ATTR") for query in panel["targets"]))

    def test_slot_timeline_and_handoff_use_one_job_wide_population(self):
        built = {panel["id"]: panel for panel in panels(ton_blockchain.build())}
        for panel_id in (41, 42):
            with self.subTest(panel=panel_id):
                expressions = " ".join(query["expr"] for query in built[panel_id]["targets"])
                self.assertIn('job=~"$job"', expressions)
                self.assertNotIn("$instance", expressions)
                retained = [query["expr"] for query in built[panel_id]["targets"]
                            if "recent_max_seconds" in query["expr"]]
                self.assertTrue(retained)
                self.assertTrue(all("job, instance" in expr for expr in retained))

    def test_processing_tails_cover_cpu_and_exact_attributed_maxima(self):
        built = {panel["id"]: panel for panel in panels(ton_blockchain.build())}
        for panel_id in (8, 56):
            expressions = " ".join(query["expr"] for query in built[panel_id]["targets"])
            self.assertIn('clock="cpu"', expressions)
            self.assertIn('result="ok"', expressions)
            self.assertNotIn('result="error"', expressions)
        for panel_id in (51, 52, 57):
            refs = {query["refId"] for query in built[panel_id]["targets"]}
            self.assertTrue(any(ref.startswith("ATTR") for ref in refs))
        for panel_id in (51, 52):
            expressions = " ".join(query["expr"] for query in built[panel_id]["targets"])
            self.assertIn('result="ok"', expressions)
            self.assertIn('result="error"', expressions)
        for panel_id in (53, 54):
            panel = built[panel_id]
            expressions = " ".join(query["expr"] for query in panel["targets"])
            self.assertIn('result=~"ok|error"', expressions)
            self.assertTrue(all("{{result}}" in query.get("legendFormat", "")
                                for query in panel["targets"]))

    def test_triage_rate_thresholds_use_fixed_windows(self):
        built = {panel["id"]: panel for panel in panels(ton_overview.build())}
        for panel_id in (39, 43, 44, 45):
            with self.subTest(panel=panel_id):
                expressions = [query["expr"] for query in built[panel_id]["targets"]
                               if "ton_actor_worker_busy_ticks_total" in query["expr"]
                               or "wire_dropped_total" in query["expr"]]
                self.assertTrue(expressions)
                self.assertTrue(all("[5m]" in expr for expr in expressions))
                self.assertTrue(all("$__rate_interval" not in expr for expr in expressions))

    def test_failure_percentiles_keep_healthy_active_nodes(self):
        panel = next(panel for panel in panels(ton_overview.build()) if panel["id"] == 31)
        drawn = [query for query in panel["targets"] if not query["refId"].startswith("ATTR")]
        self.assertTrue(drawn)
        self.assertTrue(all(" or 0 * " in query["expr"] for query in drawn))

    def test_job_scope_rejects_instance_filter(self):
        dashboard = ton_actors.build()
        item = next(panel for panel in panels(dashboard) if panel.get("targets"))
        item["_queryScope"] = "job"
        item["targets"][0]["expr"] = 'up{instance=~"$instance"}'
        with self.assertRaisesRegex(ValueError, "narrowed by \\$instance"):
            validate_dashboard(dashboard)

    def test_duplicate_ref_id_is_rejected(self):
        dashboard = ton_blockchain.build()
        item = next(panel for panel in panels(dashboard) if len(panel.get("targets", [])) > 1)
        item["targets"][1]["refId"] = item["targets"][0]["refId"]
        with self.assertRaisesRegex(ValueError, "duplicate refId"):
            validate_dashboard(dashboard)

    def test_malformed_legend_label_is_rejected(self):
        dashboard = ton_network.build()
        item = next(panel for panel in panels(dashboard) if panel.get("targets"))
        item["targets"][0]["legendFormat"] = "{{direction, state}}"
        with self.assertRaisesRegex(ValueError, "invalid label"):
            validate_dashboard(dashboard)

    def test_overlap_is_rejected(self):
        dashboard = ton_overview.build()
        visible = [panel for panel in dashboard["panels"] if panel["type"] != "row"]
        visible[1]["gridPos"] = copy.deepcopy(visible[0]["gridPos"])
        with self.assertRaisesRegex(ValueError, "overlaps"):
            validate_dashboard(dashboard)


if __name__ == "__main__":
    unittest.main()
