"""Regression tests for Silver customer transformations."""

import unittest
from datetime import date

from pyspark.sql.types import DateType, IntegerType

from pipeline.transform import standardise_customers
from pipeline.spark_session import create_spark_session


class TestCustomerTransform(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = create_spark_session(
            "customer-transform-regression-tests"
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def make_customer(self, **overrides):
        """Create a valid customer fixture with optional overrides."""

        record = {
            "customer_id": "customer-001",
            "id_number": "*********6440",
            "first_name": "Nicole",
            "last_name": "Maluleke",
            "dob": "1976-05-16",
            "gender": "F",
            "province": "Limpopo",
            "income_band": "LOW",
            "segment": "MASS",
            "risk_score": "7",
            "kyc_status": "VERIFIED",
            "product_flags": "SA",
        }

        record.update(overrides)

        return record

    def transform(self, records):
        """Create and transform customer records."""

        source = self.spark.createDataFrame(
            records,
            schema="""
                customer_id string,
                id_number string,
                first_name string,
                last_name string,
                dob string,
                gender string,
                province string,
                income_band string,
                segment string,
                risk_score string,
                kyc_status string,
                product_flags string
            """,
        )

        return standardise_customers(source)

    def assert_flagged(self, record, flag):
        self.assertIn(flag, record["dq_flags"])
        self.assertEqual(record["dq_flag"], flag)

    def test_valid_customer_is_accepted(self):
        result = self.transform([
            self.make_customer()
        ])

        try:
            row = result.first()

            self.assertFalse(row["_is_quarantined"])
            self.assertEqual(row["dq_flags"], [])
            self.assertIsNone(row["dq_detail"])
            self.assertEqual(row["customer_id"], "customer-001")
            self.assertEqual(row["risk_score"], 7)
            self.assertEqual(row["dob"], date(1976, 5, 16))

        finally:
            result.unpersist()

    def test_text_fields_are_trimmed_and_uppercased(self):
        result = self.transform([
            self.make_customer(
                province="  limpopo  ",
                income_band=" low ",
                segment=" mass ",
                kyc_status=" verified ",
                first_name=" Nicole ",
            )
        ])

        try:
            row = result.first()

            self.assertEqual(row["province"], "limpopo")
            self.assertEqual(row["income_band"], "LOW")
            self.assertEqual(row["segment"], "MASS")
            self.assertEqual(row["kyc_status"], "VERIFIED")
            self.assertEqual(row["first_name"], "Nicole")

        finally:
            result.unpersist()

    def test_missing_customer_id_is_quarantined(self):
        result = self.transform([
            self.make_customer(customer_id=None)
        ])

        try:
            row = result.first()

            self.assert_flagged(row, "NULL_REQUIRED")
            self.assertTrue(row["_is_quarantined"])
            self.assertIsNotNone(row["dq_detail"])

        finally:
            result.unpersist()

    def test_blank_province_is_quarantined(self):
        result = self.transform([
            self.make_customer(province="   ")
        ])

        try:
            row = result.first()

            self.assert_flagged(row, "NULL_REQUIRED")
            self.assertTrue(row["_is_quarantined"])
            self.assertIsNone(row["province"])

        finally:
            result.unpersist()

    def test_invalid_dob_is_quarantined(self):
        result = self.transform([
            self.make_customer(dob="not-a-date")
        ])

        try:
            row = result.first()

            self.assert_flagged(row, "DATE_FORMAT")
            self.assertTrue(row["_is_quarantined"])
            self.assertIsNone(row["dob"])
            self.assertEqual(row["dob_raw"], "not-a-date")

        finally:
            result.unpersist()

    def test_alternative_date_format_is_flagged_but_accepted(self):
        result = self.transform([
            self.make_customer(dob="16/05/1976")
        ])

        try:
            row = result.first()

            self.assertIn("DATE_FORMAT", row["dq_flags"])
            self.assertFalse(row["_is_quarantined"])
            self.assertEqual(row["dob"], date(1976, 5, 16))
            self.assertIsNone(row["dq_detail"])

        finally:
            result.unpersist()

    def test_risk_score_below_range_is_quarantined(self):
        result = self.transform([
            self.make_customer(risk_score="0")
        ])

        try:
            row = result.first()

            self.assert_flagged(row, "TYPE_MISMATCH")
            self.assertTrue(row["_is_quarantined"])

        finally:
            result.unpersist()

    def test_risk_score_above_range_is_quarantined(self):
        result = self.transform([
            self.make_customer(risk_score="11")
        ])

        try:
            row = result.first()

            self.assert_flagged(row, "TYPE_MISMATCH")
            self.assertTrue(row["_is_quarantined"])

        finally:
            result.unpersist()

    def test_non_numeric_risk_score_is_quarantined(self):
        result = self.transform([
            self.make_customer(risk_score="invalid")
        ])

        try:
            row = result.first()

            self.assert_flagged(row, "TYPE_MISMATCH")
            self.assertTrue(row["_is_quarantined"])
            self.assertIsNone(row["risk_score"])

        finally:
            result.unpersist()

    def test_future_dob_is_quarantined(self):
        result = self.transform([
            self.make_customer(dob="2099-01-01")
        ])

        try:
            row = result.first()

            self.assert_flagged(row, "TYPE_MISMATCH")
            self.assertTrue(row["_is_quarantined"])

        finally:
            result.unpersist()

    def test_multiple_errors_preserve_flag_priority(self):
        result = self.transform([
            self.make_customer(
                customer_id=None,
                dob="not-a-date",
                risk_score="invalid",
            )
        ])

        try:
            row = result.first()

            self.assertEqual(
                row["dq_flags"],
                [
                    "NULL_REQUIRED",
                    "TYPE_MISMATCH",
                    "DATE_FORMAT",
                ],
            )

            self.assertEqual(
                row["dq_flag"],
                "NULL_REQUIRED",
            )

            self.assertTrue(row["_is_quarantined"])

        finally:
            result.unpersist()

    def test_duplicate_customer_ids_raise_value_error(self):
        records = [
            self.make_customer(),
            self.make_customer(
                first_name="Thulani",
                last_name="Abrahams",
            ),
        ]

        with self.assertRaisesRegex(
            ValueError,
            "duplicate values for customer_id",
        ):
            self.transform(records)

    def test_missing_required_column_raises_value_error(self):
        source = self.spark.createDataFrame([
            {
                "customer_id": "customer-001",
                "gender": "F",
                "province": "Limpopo",
                "income_band": "LOW",
                "segment": "MASS",
                "risk_score": "7",
                "kyc_status": "VERIFIED",
            }
        ])

        with self.assertRaisesRegex(
            ValueError,
            "missing required columns",
        ):
            standardise_customers(source)

    def test_output_data_types_are_standardised(self):
        result = self.transform([
            self.make_customer()
        ])

        try:
            schema = {
                field.name: field.dataType
                for field in result.schema.fields
            }

            self.assertIsInstance(schema["dob"], DateType)
            self.assertIsInstance(
                schema["risk_score"],
                IntegerType,
            )

        finally:
            result.unpersist()


if __name__ == "__main__":
    unittest.main()