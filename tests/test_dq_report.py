"""Regression tests for the Gold/Silver DQ report."""

import unittest

from pipeline.transform import build_dq_report
from pipeline.spark_session import create_spark_session


class TestDQReport(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = create_spark_session(
            "dq-report-regression-tests"
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_null_required_counts_all_source_tables(self):
        """NULL_REQUIRED must include accounts, customers and transactions."""

        accounts = self.spark.createDataFrame(
            [(["NULL_REQUIRED"], False)],
            "dq_flags array<string>, _is_quarantined boolean",
        )

        customers = self.spark.createDataFrame(
            [(["NULL_REQUIRED"], True)],
            "dq_flags array<string>, _is_quarantined boolean",
        )

        transactions = self.spark.createDataFrame(
            [
                (False, True, False, False, False, False, True),
                (False, False, False, False, False, False, False),
            ],
            [
                "_dq_orphan_account",
                "_dq_null_required",
                "amount_is_string",
                "_dq_type_mismatch",
                "_dq_date_format",
                "_dq_currency_variant",
                "_is_quarantined",
            ],
        )

        duplicate_audit = self.spark.createDataFrame(
            [
                (False, True, False, False, False, False),
            ],
            [
                "_dq_orphan_account",
                "_dq_null_required",
                "amount_is_string",
                "_dq_type_mismatch",
                "_dq_date_format",
                "_dq_currency_variant",
            ],
        )

        dq_config = {
            "dq_rules": {
                "duplicate_transactions": {
                    "enabled": True,
                    "action": "DEDUPLICATE_AND_AUDIT",
                },
                "orphaned_transactions": {
                    "enabled": True,
                    "action": "QUARANTINE",
                },
                "invalid_types": {
                    "enabled": True,
                    "action": "QUARANTINE",
                },
                "invalid_dates": {
                    "enabled": True,
                    "action": "NORMALISE_OR_QUARANTINE",
                },
                "currency_variants": {
                    "enabled": True,
                    "action": "NORMALISE",
                },
                "missing_required_fields": {
                    "enabled": True,
                    "action": "QUARANTINE",
                },
            }
        }

        report = build_dq_report(
            accounts,
            customers,
            transactions,
            duplicate_audit,
            {
                "accounts": 2,
                "transactions": 3,
                "customers": 2,
            },
            dq_config,
            10,
        )

        issue = next(
            item
            for item in report["dq_issues"]
            if item["issue_type"] == "missing_required_fields"
        )

        self.assertEqual(issue["records_affected"], 4)
        self.assertEqual(issue["records_in_output"], 1)
        self.assertEqual(issue["percentage_of_total"], 57.14)
        self.assertEqual(issue["handling_action"], "QUARANTINE")


    def test_type_mismatch_includes_all_sources_and_excludes_quarantine(self):
        """Type mismatches include retained source and duplicate-audit records."""

        accounts = self.spark.createDataFrame(
            [],
            "dq_flags array<string>, _is_quarantined boolean",
        )

        customers = self.spark.createDataFrame(
            [],
            "dq_flags array<string>, _is_quarantined boolean",
        )

        transactions = self.spark.createDataFrame(
            [
                (False, False, True, True, False, False, True),
                (False, False, False, True, False, False, True),
                (False, False, False, True, False, True, True),
                (False, False, False, False, False, False, False),
            ],
            [
                "_dq_orphan_account",
                "_dq_null_required",
                "amount_is_string",
                "_dq_type_mismatch",
                "_dq_date_format",
                "_dq_currency_variant",
                "_is_quarantined",
            ],
        )

        duplicate_audit = self.spark.createDataFrame(
            [
                (False, False, False, True, False, False),
            ],
            [
                "_dq_orphan_account",
                "_dq_null_required",
                "amount_is_string",
                "_dq_type_mismatch",
                "_dq_date_format",
                "_dq_currency_variant",
            ],
        )

        dq_config = {
            "dq_rules": {
                "invalid_types": {
                    "enabled": True,
                    "action": "QUARANTINE",
                }
            }
        }

        report = build_dq_report(
            accounts,
            customers,
            transactions,
            duplicate_audit,
            {
                "accounts": 0,
                "transactions": 5,
                "customers": 0,
            },
            dq_config,
            1,
        )

        issue = next(
            item
            for item in report["dq_issues"]
            if item["issue_type"] == "invalid_types"
        )

        self.assertEqual(issue["records_affected"], 4)
        self.assertEqual(issue["percentage_of_total"], 80.0)
        self.assertEqual(issue["records_in_output"], 0)
        self.assertEqual(issue["handling_action"], "QUARANTINE")

    def test_report_preserves_official_schema(self):
        """The DQ report must retain its official structure."""

        accounts = self.spark.createDataFrame(
            [([], False)],
            "dq_flags array<string>, _is_quarantined boolean",
        )

        customers = self.spark.createDataFrame(
            [([], False)],
            "dq_flags array<string>, _is_quarantined boolean",
        )

        transactions = self.spark.createDataFrame(
            [],
            """
            _dq_orphan_account boolean,
            _dq_null_required boolean,
            amount_is_string boolean,
            _dq_type_mismatch boolean,
            _dq_date_format boolean,
            _dq_currency_variant boolean,
            _is_quarantined boolean
            """,
        )

        duplicate_audit = self.spark.createDataFrame(
            [],
            """
            _dq_orphan_account boolean,
            _dq_null_required boolean,
            amount_is_string boolean,
            _dq_type_mismatch boolean,
            _dq_date_format boolean,
            _dq_currency_variant boolean
            """,
        )

        report = build_dq_report(
            accounts,
            customers,
            transactions,
            duplicate_audit,
            {
                "accounts": 1,
                "transactions": 0,
                "customers": 1,
            },
            {
                "dq_rules": {
                    "missing_required_fields": {
                        "enabled": True,
                        "action": "QUARANTINE",
                    }
                }
            },
            5,
        )

        self.assertEqual(
            report["$schema"],
            "nedbank-de-challenge/dq-report/v1",
        )

        self.assertEqual(report["stage"], "2")

        self.assertIn("source_record_counts", report)
        self.assertIn("dq_issues", report)
        self.assertIn("gold_layer_record_counts", report)
        self.assertIn("execution_duration_seconds", report)


if __name__ == "__main__":
    unittest.main()