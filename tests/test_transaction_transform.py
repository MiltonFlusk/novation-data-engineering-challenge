"""Regression tests for Silver transaction transformations."""

import tempfile
import unittest

from datetime import datetime
from pathlib import Path

from pyspark.sql.types import (
    BooleanType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from pipeline.transform import standardise_transactions
from pipeline.spark_session import create_spark_session


class TestTransactionTransform(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = create_spark_session(
            "transaction-transform-regression-tests"
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def make_transaction(self, **overrides):
        """Create a valid transaction fixture."""

        record = {
            "account_id": "account-001",
            "amount": "1250.50",
            "channel": "POS",
            "currency": "ZAR",
            "location": {
                "province": "Western Cape",
            },
            "metadata": {
                "retry_flag": False,
            },
            "transaction_date": "2026-01-15",
            "transaction_id": "transaction-001",
            "transaction_time": "10:30:00",
            "transaction_type": "DEBIT",
            "amount_is_string": False,
            "ingestion_timestamp": datetime(
                2026, 1, 15, 10, 31, 0
            ),
            "source_file": "transactions.jsonl",
            "merchant_category": "RETAIL",
            "merchant_subcategory": "GROCERY",
        }

        record.update(overrides)
        return record

    @classmethod
    def transaction_schema(cls):
        """Explicit schema matching the Bronze transaction structure."""

        location_schema = StructType([
            StructField("province", StringType(), True),
        ])

        metadata_schema = StructType([
            StructField("retry_flag", BooleanType(), True),
        ])

        return StructType([
            StructField("account_id", StringType(), True),
            StructField("amount", StringType(), True),
            StructField("channel", StringType(), True),
            StructField("currency", StringType(), True),
            StructField("location", location_schema, True),
            StructField("metadata", metadata_schema, True),
            StructField("transaction_date", StringType(), True),
            StructField("transaction_id", StringType(), True),
            StructField("transaction_time", StringType(), True),
            StructField("transaction_type", StringType(), True),
            StructField("amount_is_string", BooleanType(), True),
            StructField(
                "ingestion_timestamp",
                TimestampType(),
                True,
            ),
            StructField("source_file", StringType(), True),
            StructField("merchant_category", StringType(), True),
            StructField(
                "merchant_subcategory",
                StringType(),
                True,
            ),
        ])

    def make_accounts(self):
        """Create valid and quarantined account references."""

        return self.spark.createDataFrame(
            [
                ("account-001", False),
                ("account-002", False),
                ("account-003", True),
            ],
            """
                account_id string,
                _is_quarantined boolean
            """,
        )

    def transform(self, records):
        """Transform transactions using isolated temporary staging."""

        source = self.spark.createDataFrame(
            records,
            schema=self.transaction_schema(),
        )

        accounts = self.make_accounts()
        temporary_directory = tempfile.TemporaryDirectory()

        staging_path = (
            Path(temporary_directory.name)
            / "ranked_transactions"
        )

        try:
            retained, duplicate_audit = standardise_transactions(
                source,
                accounts,
                staging_path,
            )

            return retained, duplicate_audit, temporary_directory

        except Exception:
            temporary_directory.cleanup()
            raise

    def assert_flagged(self, record, flag):
        self.assertIn(flag, record["dq_flags"])
        self.assertEqual(record["dq_flag"], flag)

    def test_valid_transaction_is_accepted(self):
        retained, audit, temp_dir = self.transform([
            self.make_transaction()
        ])

        try:
            row = retained.first()

            self.assertFalse(row["_is_quarantined"])
            self.assertEqual(row["dq_flags"], [])
            self.assertIsNone(row["dq_detail"])
            self.assertEqual(
                row["transaction_id"],
                "transaction-001",
            )
            self.assertEqual(row["currency"], "ZAR")
            self.assertEqual(audit.count(), 0)

        finally:
            temp_dir.cleanup()

    def test_text_fields_are_standardised(self):
        retained, audit, temp_dir = self.transform([
            self.make_transaction(
                channel="  pos ",
                transaction_type=" debit ",
                account_id=" account-001 ",
            )
        ])

        try:
            row = retained.first()

            self.assertEqual(row["channel"], "POS")
            self.assertEqual(row["transaction_type"], "DEBIT")
            self.assertEqual(row["account_id"], "account-001")

        finally:
            temp_dir.cleanup()

    def test_currency_variant_is_normalised(self):
        retained, audit, temp_dir = self.transform([
            self.make_transaction(currency="R")
        ])

        try:
            row = retained.first()

            self.assertEqual(row["currency"], "ZAR")
            self.assertIn("CURRENCY_VARIANT", row["dq_flags"])
            self.assertEqual(
                row["dq_flag"],
                "CURRENCY_VARIANT",
            )
            self.assertFalse(row["_is_quarantined"])

        finally:
            temp_dir.cleanup()

    def test_invalid_amount_is_quarantined(self):
        retained, audit, temp_dir = self.transform([
            self.make_transaction(amount="not-a-number")
        ])

        try:
            row = retained.first()

            self.assertTrue(row["_is_quarantined"])
            self.assert_flagged(row, "TYPE_MISMATCH")
            self.assertIsNone(row["amount"])
            self.assertIn(
                "cannot be converted",
                row["dq_detail"],
            )

        finally:
            temp_dir.cleanup()

    def test_json_string_amount_is_quarantined(self):
        retained, audit, temp_dir = self.transform([
            self.make_transaction(
                amount="1250.50",
                amount_is_string=True,
            )
        ])

        try:
            row = retained.first()

            self.assertTrue(row["_is_quarantined"])
            self.assert_flagged(row, "TYPE_MISMATCH")
            self.assertEqual(row["amount"], 1250.50)
            self.assertIn(
                "JSON string",
                row["dq_detail"],
            )

        finally:
            temp_dir.cleanup()

    def test_unrecognised_currency_is_quarantined(self):
        retained, audit, temp_dir = self.transform([
            self.make_transaction(currency="XYZ")
        ])

        try:
            row = retained.first()

            self.assertTrue(row["_is_quarantined"])
            self.assert_flagged(row, "TYPE_MISMATCH")
            self.assertEqual(row["currency"], "XYZ")
            self.assertIn(
                "not recognised",
                row["dq_detail"],
            )

        finally:
            temp_dir.cleanup()

    def test_alternative_date_format_is_accepted(self):
        retained, audit, temp_dir = self.transform([
            self.make_transaction(
                transaction_date="15/01/2026"
            )
        ])

        try:
            row = retained.first()

            self.assertFalse(row["_is_quarantined"])
            self.assert_flagged(row, "DATE_FORMAT")
            self.assertEqual(
                str(row["transaction_date"]),
                "2026-01-15",
            )

        finally:
            temp_dir.cleanup()

    def test_invalid_date_is_quarantined(self):
        retained, audit, temp_dir = self.transform([
            self.make_transaction(
                transaction_date="not-a-date"
            )
        ])

        try:
            row = retained.first()

            self.assertTrue(row["_is_quarantined"])
            self.assert_flagged(row, "DATE_FORMAT")
            self.assertIsNone(row["transaction_date"])

        finally:
            temp_dir.cleanup()

    def test_orphaned_account_is_quarantined(self):
        retained, audit, temp_dir = self.transform([
            self.make_transaction(
                account_id="unknown-account"
            )
        ])

        try:
            row = retained.first()

            self.assertTrue(row["_is_quarantined"])
            self.assert_flagged(row, "ORPHANED_ACCOUNT")
            self.assertIn(
                "does not exist or is invalid",
                row["dq_detail"],
            )

        finally:
            temp_dir.cleanup()

    def test_quarantined_account_reference_is_rejected(self):
        retained, audit, temp_dir = self.transform([
            self.make_transaction(
                account_id="account-003"
            )
        ])

        try:
            row = retained.first()

            self.assertTrue(row["_is_quarantined"])
            self.assert_flagged(row, "ORPHANED_ACCOUNT")

        finally:
            temp_dir.cleanup()

    def test_missing_transaction_id_is_quarantined(self):
        retained, audit, temp_dir = self.transform([
            self.make_transaction(transaction_id=None)
        ])

        try:
            row = retained.first()

            self.assertTrue(row["_is_quarantined"])
            self.assert_flagged(row, "NULL_REQUIRED")
            self.assertEqual(retained.count(), 1)
            self.assertEqual(audit.count(), 0)

        finally:
            temp_dir.cleanup()

    def test_missing_required_amount_is_quarantined(self):
        retained, audit, temp_dir = self.transform([
            self.make_transaction(amount=None)
        ])

        try:
            row = retained.first()

            self.assertTrue(row["_is_quarantined"])
            self.assert_flagged(row, "NULL_REQUIRED")
            self.assertIn(
                "Missing transaction amount",
                row["dq_detail"],
            )

        finally:
            temp_dir.cleanup()

    def test_invalid_transaction_time_is_quarantined(self):
        retained, audit, temp_dir = self.transform([
            self.make_transaction(
                transaction_time="not-a-time"
            )
        ])

        try:
            row = retained.first()

            self.assertTrue(row["_is_quarantined"])
            self.assert_flagged(row, "DATE_FORMAT")
            self.assertIn(
                "cannot be parsed",
                row["dq_detail"],
            )

        finally:
            temp_dir.cleanup()

    def test_duplicate_transaction_is_audited(self):
        retained, audit, temp_dir = self.transform([
            self.make_transaction(),
            self.make_transaction(
                amount="1500.00",
                ingestion_timestamp=datetime(
                    2026, 1, 15, 10, 32, 0
                ),
                source_file="transactions_2.jsonl",
            ),
        ])

        try:
            retained_row = retained.first()
            audit_rows = audit.collect()

            self.assertEqual(retained.count(), 1)
            self.assertEqual(len(audit_rows), 1)

            self.assertTrue(
                retained_row["_duplicate_group_size"] > 1
            )
            self.assertIn(
                "DUPLICATE_DEDUPED",
                retained_row["dq_flags"],
            )

            self.assertEqual(
                audit_rows[0]["retained_transaction_id"],
                "transaction-001",
            )
            self.assertFalse(
                audit_rows[0]["investigation_required"]
            )

        finally:
            temp_dir.cleanup()

    def test_non_retry_transaction_is_preferred(self):
        retained, audit, temp_dir = self.transform([
            self.make_transaction(
                amount="1500.00",
                metadata={"retry_flag": True},
                ingestion_timestamp=datetime(
                    2026, 1, 15, 10, 31, 0
                ),
                source_file="retry.jsonl",
            ),
            self.make_transaction(
                amount="1250.50",
                metadata={"retry_flag": False},
                ingestion_timestamp=datetime(
                    2026, 1, 15, 10, 32, 0
                ),
                source_file="original.jsonl",
            ),
        ])

        try:
            row = retained.first()

            self.assertEqual(row["amount"], 1250.50)
            self.assertFalse(row["retry_flag"])
            self.assertEqual(audit.count(), 1)

        finally:
            temp_dir.cleanup()

    def test_earliest_transaction_timestamp_is_preferred(self):
        retained, audit, temp_dir = self.transform([
            self.make_transaction(
                amount="1500.00",
                transaction_time="11:00:00",
                ingestion_timestamp=datetime(
                    2026, 1, 15, 10, 31, 0
                ),
                source_file="later.jsonl",
            ),
            self.make_transaction(
                amount="1250.50",
                transaction_time="09:00:00",
                ingestion_timestamp=datetime(
                    2026, 1, 15, 10, 32, 0
                ),
                source_file="earlier.jsonl",
            ),
        ])

        try:
            row = retained.first()

            self.assertEqual(row["amount"], 1250.50)
            self.assertEqual(
                row["transaction_time"],
                "09:00:00",
            )
            self.assertEqual(audit.count(), 1)

        finally:
            temp_dir.cleanup()

    def test_multiple_dq_flags_preserve_priority(self):
        retained, audit, temp_dir = self.transform([
            self.make_transaction(
                account_id="unknown-account",
                amount="not-a-number",
                currency="XYZ",
                transaction_date="not-a-date",
            )
        ])

        try:
            row = retained.first()

            self.assertTrue(row["_is_quarantined"])
            self.assertEqual(
                row["dq_flag"],
                "ORPHANED_ACCOUNT",
            )

            self.assertEqual(
                row["dq_flags"],
                [
                    "ORPHANED_ACCOUNT",
                    "TYPE_MISMATCH",
                    "DATE_FORMAT",
                ],
            )

        finally:
            temp_dir.cleanup()

    def test_unix_timestamp_date_is_supported(self):
        retained, audit, temp_dir = self.transform([
            self.make_transaction(
                transaction_date="1768435200"
            )
        ])

        try:
            row = retained.first()

            self.assertFalse(row["_is_quarantined"])
            self.assertEqual(
                str(row["transaction_date"]),
                "2026-01-15",
            )

        finally:
            temp_dir.cleanup()

    def test_duplicate_group_requires_investigation(self):
        retained, audit, temp_dir = self.transform([
            self.make_transaction(),
            self.make_transaction(
                amount="1300.00",
                source_file="transactions_2.jsonl",
            ),
            self.make_transaction(
                amount="1400.00",
                source_file="transactions_3.jsonl",
            ),
        ])

        try:
            self.assertEqual(retained.count(), 1)
            self.assertEqual(audit.count(), 2)

            audit_rows = audit.collect()

            self.assertTrue(
                all(
                    row["investigation_required"]
                    for row in audit_rows
                )
            )

        finally:
            temp_dir.cleanup()


if __name__ == "__main__":
    unittest.main()