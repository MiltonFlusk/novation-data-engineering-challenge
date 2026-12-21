"""Regression tests for Gold-layer provisioning."""

import unittest

from pyspark.sql import functions as F

from pipeline.provision import (
    ACCOUNT_COLUMNS,
    CUSTOMER_COLUMNS,
    FACT_COLUMNS,
    _stable_surrogate_key,
)
from pipeline.spark_session import create_spark_session


class TestGoldProvisioning(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = create_spark_session(
            "gold-provisioning-regression-tests"
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_gold_schema_definitions(self):
        """Gold schemas must retain their expected column counts."""

        self.assertEqual(len(CUSTOMER_COLUMNS), 9)
        self.assertEqual(len(ACCOUNT_COLUMNS), 11)
        self.assertEqual(len(FACT_COLUMNS), 15)

        self.assertEqual(len(CUSTOMER_COLUMNS), len(set(CUSTOMER_COLUMNS)))
        self.assertEqual(len(ACCOUNT_COLUMNS), len(set(ACCOUNT_COLUMNS)))
        self.assertEqual(len(FACT_COLUMNS), len(set(FACT_COLUMNS)))

    def test_surrogate_keys_are_deterministic(self):
        """The same natural key must produce the same surrogate key."""

        source = self.spark.createDataFrame(
            [("C001",), ("C002",), ("C003",)],
            ["customer_id"],
        )

        first = _stable_surrogate_key(
            source,
            "customer_id",
            "customer_sk",
        )

        second = _stable_surrogate_key(
            source,
            "customer_id",
            "customer_sk",
        )

        first_values = {
            row["customer_id"]: row["customer_sk"]
            for row in first.collect()
        }

        second_values = {
            row["customer_id"]: row["customer_sk"]
            for row in second.collect()
        }

        self.assertEqual(first_values, second_values)

        for key in first_values.values():
            self.assertGreater(key, 0)

    def test_different_natural_keys_produce_different_surrogate_keys(self):
        """Different natural keys must not share surrogate keys."""

        source = self.spark.createDataFrame(
            [("C001",), ("C002",), ("C003",)],
            ["customer_id"],
        )

        result = _stable_surrogate_key(
            source,
            "customer_id",
            "customer_sk",
        )

        keys = [
            row["customer_sk"]
            for row in result.select("customer_sk").collect()
        ]

        self.assertEqual(len(keys), len(set(keys)))

    def test_customer_dimension_builds_correctly(self):
        """Customer dimension normalises fields and calculates age bands."""

        from datetime import date
        from pipeline.provision import build_dim_customers

        rows = [
            ("C001", " f ", "western cape", "HIGH", "RETAIL", 8, " verified ", "1966-12-17"),
            ("C002", "M", "Gauteng", "MEDIUM", "BUSINESS", 5, "PENDING", "2001-12-17"),
        ]

        schema = """
            customer_id STRING,
            gender STRING,
            province STRING,
            income_band STRING,
            segment STRING,
            risk_score INT,
            kyc_status STRING,
            dob STRING
        """

        customers = self.spark.createDataFrame(
            self.spark.sparkContext.parallelize(rows),
            schema,
        )

        result = build_dim_customers(
            customers,
            date(2026, 12, 17),
        )

        records = {
            row["customer_id"]: row.asDict()
            for row in result.collect()
        }

        self.assertEqual(records["C001"]["gender"], "F")
        self.assertEqual(records["C001"]["province"], "WESTERN CAPE")
        self.assertEqual(records["C001"]["kyc_status"], "VERIFIED")
        self.assertEqual(records["C001"]["age_band"], "56-65")

        self.assertEqual(records["C002"]["age_band"], "18-25")

        self.assertEqual(result.columns, CUSTOMER_COLUMNS)

    def test_customer_dimension_rejects_invalid_risk_score(self):
        """Risk scores outside 1–10 must be rejected."""

        from datetime import date
        from pipeline.provision import build_dim_customers

        rows = [
            ("C001", "F", "GAUTENG", "HIGH", "RETAIL", 11, "VERIFIED", "1990-01-01"),
        ]

        schema = """
            customer_id STRING,
            gender STRING,
            province STRING,
            income_band STRING,
            segment STRING,
            risk_score INT,
            kyc_status STRING,
            dob STRING
        """

        customers = self.spark.createDataFrame(
            self.spark.sparkContext.parallelize(rows),
            schema,
        )

        with self.assertRaises(ValueError):
            build_dim_customers(
                customers,
                date(2026, 12, 17),
            )
    def test_account_dimension_builds_correctly(self):
        """Account dimension validates customer relationships and schema."""

        from pipeline.provision import build_dim_accounts

        customer_rows = [("C001",), ("C002",)]
        customer_schema = "customer_id STRING"

        customers = self.spark.createDataFrame(
            self.spark.sparkContext.parallelize(customer_rows),
            customer_schema,
        )

        account_rows = [
            ("A001", " savings ", " active ", "2020-01-15",
             " basic ", "MOBILE", "1500.50", "C001"),
            ("A002", "CREDIT", "CLOSED", "2021-06-20",
             "PREMIUM", "WEB", "-500.00", "C002"),
        ]

        account_schema = """
            account_id STRING,
            account_type STRING,
            account_status STRING,
            open_date STRING,
            product_tier STRING,
            digital_channel STRING,
            current_balance STRING,
            customer_ref STRING
        """

        accounts = self.spark.createDataFrame(
            self.spark.sparkContext.parallelize(account_rows),
            account_schema,
        )

        result = build_dim_accounts(accounts, customers)

        records = {
            row["account_id"]: row.asDict()
            for row in result.collect()
        }

        self.assertEqual(records["A001"]["account_type"], "SAVINGS")
        self.assertEqual(records["A001"]["account_status"], "ACTIVE")
        self.assertEqual(records["A001"]["product_tier"], "BASIC")

        self.assertEqual(records["A001"]["customer_id"], "C001")
        self.assertEqual(records["A002"]["customer_id"], "C002")

        self.assertEqual(records["A001"]["credit_limit"], None)
        self.assertEqual(records["A001"]["last_activity_date"], None)

        self.assertEqual(result.columns, ACCOUNT_COLUMNS)

    def test_account_dimension_rejects_orphan_customer(self):
        """Accounts referencing absent customers must be rejected."""

        from pipeline.provision import build_dim_accounts

        customers = self.spark.createDataFrame(
            self.spark.sparkContext.parallelize([("C001",)]),
            "customer_id STRING",
        )

        accounts = self.spark.createDataFrame(
            self.spark.sparkContext.parallelize([
                ("A001", "SAVINGS", "ACTIVE", "2020-01-15",
                 "BASIC", "MOBILE", "1500.00", "C999"),
            ]),
            """
                account_id STRING,
                account_type STRING,
                account_status STRING,
                open_date STRING,
                product_tier STRING,
                digital_channel STRING,
                current_balance STRING,
                customer_ref STRING
            """,
        )

        with self.assertRaises(ValueError):
            build_dim_accounts(accounts, customers)
    def _transaction_test_frames(self, account_id="A001",
                                 province=" western cape ",
                                 dq_flag="TYPE_MISMATCH",
                                 transaction_type=" debit ",
                                 channel=" app "):
        """Create small, consistent inputs for fact-table tests."""

        accounts = self.spark.createDataFrame(
            self.spark.sparkContext.parallelize([
                ("A001", 456, "C001"),
            ]),
            """
                account_id STRING,
                account_sk LONG,
                customer_id STRING
            """,
        )

        customers = self.spark.createDataFrame(
            self.spark.sparkContext.parallelize([
                ("C001", 123, "WESTERN CAPE"),
            ]),
            """
                customer_id STRING,
                customer_sk LONG,
                province STRING
            """,
        )

        transactions = self.spark.createDataFrame(
            self.spark.sparkContext.parallelize([
                (
                    "T001",
                    account_id,
                    "2026-12-17",
                    "9:05",
                    transaction_type,
                    "GROCERIES",
                    "125.50",
                    channel,
                    "2026-12-17 10:30:00",
                    province,
                    dq_flag,
                ),
            ]),
            """
                transaction_id STRING,
                account_id STRING,
                transaction_date STRING,
                transaction_time STRING,
                transaction_type STRING,
                merchant_category STRING,
                amount STRING,
                channel STRING,
                ingestion_timestamp STRING,
                province STRING,
                dq_flag STRING
            """,
        )

        return transactions, accounts, customers

    def test_fact_transactions_builds_correctly(self):
        """Fact construction resolves dimensions and normalises fields."""

        from pipeline.provision import build_fact_transactions

        transactions, accounts, customers = (
            self._transaction_test_frames()
        )

        result = build_fact_transactions(
            transactions,
            accounts,
            customers,
        )

        record = result.first().asDict()

        self.assertEqual(result.columns, FACT_COLUMNS)
        self.assertEqual(record["transaction_id"], "T001")
        self.assertEqual(record["account_sk"], 456)
        self.assertEqual(record["customer_sk"], 123)
        self.assertEqual(record["transaction_type"], "DEBIT")
        self.assertEqual(record["channel"], "APP")
        self.assertEqual(record["province"], "WESTERN CAPE")
        self.assertEqual(record["dq_flag"], "TYPE_MISMATCH")
        self.assertEqual(record["currency"], "ZAR")
        self.assertEqual(str(record["amount"]), "125.50")
        self.assertEqual(
            record["transaction_timestamp"].strftime(
                "%Y-%m-%d %H:%M:%S"
            ),
            "2026-12-17 09:05:00",
        )
        self.assertIsNone(record["merchant_subcategory"])
        self.assertGreater(record["transaction_sk"], 0)

    def test_fact_transactions_rejects_missing_account(self):
        """Transactions referencing absent accounts must be rejected."""

        from pipeline.provision import build_fact_transactions

        transactions, accounts, customers = (
            self._transaction_test_frames(account_id="A999")
        )

        with self.assertRaisesRegex(ValueError, "accounts absent"):
            build_fact_transactions(
                transactions,
                accounts,
                customers,
            )

    def test_fact_transactions_rejects_province_mismatch(self):
        """Transaction and customer provinces must agree."""

        from pipeline.provision import build_fact_transactions

        transactions, accounts, customers = (
            self._transaction_test_frames(province="GAUTENG")
        )

        with self.assertRaisesRegex(ValueError, "province differs"):
            build_fact_transactions(
                transactions,
                accounts,
                customers,
            )

    def test_fact_transactions_rejects_invalid_dq_flag(self):
        """Unrecognised DQ flags must be rejected."""

        from pipeline.provision import build_fact_transactions

        transactions, accounts, customers = (
            self._transaction_test_frames(dq_flag="INVALID_FLAG")
        )

        with self.assertRaisesRegex(ValueError, "unrecognised dq_flag"):
            build_fact_transactions(
                transactions,
                accounts,
                customers,
            )

    def test_fact_transactions_rejects_invalid_type(self):
        """Unsupported transaction types must be rejected."""

        from pipeline.provision import build_fact_transactions

        transactions, accounts, customers = (
            self._transaction_test_frames(
                transaction_type="TRANSFER"
            )
        )

        with self.assertRaises(ValueError):
            build_fact_transactions(
                transactions,
                accounts,
                customers,
            )

    def test_fact_transactions_rejects_invalid_channel(self):
        """Unsupported transaction channels must be rejected."""

        from pipeline.provision import build_fact_transactions

        transactions, accounts, customers = (
            self._transaction_test_frames(channel="CRYPTO")
        )

        with self.assertRaises(ValueError):
            build_fact_transactions(
                transactions,
                accounts,
                customers,
            )
if __name__ == "__main__":
    unittest.main(verbosity=2)