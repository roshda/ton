import copy
import json
import unittest

from metrics.grafana.dashgen import ton_actors, ton_blockchain, ton_network, ton_overview
from metrics.grafana.dashgen.lib.core import validate_dashboard


BOARDS = (ton_actors, ton_blockchain, ton_network, ton_overview)


def panels(dashboard):
    pending = list(dashboard["panels"])
    while pending:
        item = pending.pop()
        yield item
        pending.extend(item.get("panels", []))


class DashboardGenerationTest(unittest.TestCase):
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
                             37, 41, 42, 43},
        }
        for module, panel_ids in expected.items():
            built = {panel["id"]: panel for panel in panels(module.build())}
            for panel_id in panel_ids:
                with self.subTest(board=module.__name__, panel=panel_id):
                    self.assertNotIn(
                        "$instance",
                        " ".join(query["expr"] for query in built[panel_id]["targets"]),
                    )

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
