"""Pure provenance tests for prior-only official-train Hybrid evaluation."""

import unittest

from src.module4.evaluation import (
    prior_only_hybrid_evaluation_provenance,
    validate_prior_only_hybrid_evaluation,
)


class PriorOnlyHybridProvenanceTests(unittest.TestCase):
    def setUp(self):
        self.receipt = {
            "inputs": {
                "order_products_prior": {"table": "lakehouse.instacart.order_products_prior", "snapshot_id": 101},
                "order_products_train": {"table": "lakehouse.instacart.order_products_train", "snapshot_id": 102},
                "products": {"table": "lakehouse.instacart.products", "snapshot_id": 103},
            },
            "receipt_sha256": "d" * 64,
        }

    def test_provenance_records_split_hashes_and_frequency_proxy_limit(self):
        result = prior_only_hybrid_evaluation_provenance(self.receipt)

        self.assertEqual(result["status"], "provenance_validated")
        self.assertEqual(result["prior_snapshot_id"], 101)
        self.assertEqual(result["official_train_snapshot_id"], 102)
        self.assertEqual(result["product_catalog_snapshot_id"], 103)
        self.assertEqual(result["source_receipt_sha256"], "d" * 64)
        self.assertFalse(result["official_train_used_for_fit"])
        self.assertFalse(result["official_train_used_for_tuning"])
        self.assertIn("not claimed", result["streaming_trend_equivalence"])

    def test_wrong_split_is_rejected(self):
        for values in (
            {"prior_eval_set": "prior_and_train", "truth_eval_set": "train"},
            {"prior_eval_set": "prior", "truth_eval_set": "prior"},
        ):
            with self.subTest(values=values), self.assertRaisesRegex(ValueError, "requires prior-only"):
                prior_only_hybrid_evaluation_provenance(self.receipt, **values)

    def test_acceptance_gate_requires_matching_receipts_and_cohorts(self):
        provenance = prior_only_hybrid_evaluation_provenance(self.receipt)
        methods = {
            "als",
            "trend_only_prior_frequency",
            "global_popularity",
            "personal_frequency",
            "hybrid_3way_als",
        }
        metric_row = {
            "status": "evaluated",
            "evaluated_users": 10,
            "precision_at_k": 0.1,
            "recall_at_k": 0.2,
            "map_at_k": 0.15,
            "ndcg_at_k": 0.25,
        }
        evaluation = {
            "status": "evaluated",
            "run_id": "fixture-run",
            "model_version": "als-fixture",
            "source_code_sha256": "e" * 64,
            "als_parameters": {"rank": 16},
            "catalog_size": 20,
            "cold_start_summary": {"users_without_user_factors": 1},
            "provenance": provenance,
            "candidate_policy": {
                "output_top_k": 20,
                "epsilon": 1e-12,
                "output_order": "descending unrounded hybrid score, then ascending product_id",
                "weights": {"alpha": 0.5, "beta": 0.2, "gamma": 0.3},
            },
            "cohorts": {
                name: {
                    "metrics": {
                        method: {k: dict(metric_row) for k in ("5", "10", "20")}
                        for method in methods
                    }
                }
                for name in ("all_official_train_users", "warm_users_and_all_truth_items")
            },
        }

        validate_prior_only_hybrid_evaluation(evaluation, self.receipt)

        evaluation["cohorts"]["all_official_train_users"]["metrics"].pop("hybrid_3way_als")
        with self.assertRaisesRegex(ValueError, "cohort all_official_train_users is incomplete"):
            validate_prior_only_hybrid_evaluation(evaluation, self.receipt)


if __name__ == "__main__":
    unittest.main()
