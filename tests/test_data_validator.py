import unittest
from copy import deepcopy

from src.data_validator import validate_orders


class TestDataValidator(unittest.TestCase):

    def setUp(self):
        self.order = {
            "id": "ORD001",
            "currency": "MXN",
            "total_amount": "1000.00"
        }

    def test_01_valid_orders(self):
        self.assertIsNone(validate_orders([self.order]))

    def test_02_empty_extraction(self):
        self.assertIsNone(validate_orders([]))

    def test_03_invalid_data_type(self):
        for value in [None, {}, "invalid", 123]:
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    validate_orders(value)

    def test_04_invalid_order_type(self):
        for value in [None, [], "invalid", 123]:
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    validate_orders([value])

    def test_05_invalid_order_id(self):
        for value in [None, "", "   ", 123]:
            with self.subTest(value=value):
                order = deepcopy(self.order)
                order["id"] = value

                with self.assertRaises(ValueError):
                    validate_orders([order])

    def test_06_invalid_currency(self):
        for value in [
            None, 123, "", "mxn", "MX",
            "USDD", "MX1", "MÑN", " MXN "
        ]:
            with self.subTest(value=value):
                order = deepcopy(self.order)
                order["currency"] = value

                with self.assertRaises(ValueError):
                    validate_orders([order])

    def test_07_invalid_amount(self):
        for value in [None, "", "invalid", [], {}]:
            with self.subTest(value=value):
                order = deepcopy(self.order)
                order["total_amount"] = value

                with self.assertRaises(ValueError):
                    validate_orders([order])

    def test_08_non_finite_amount(self):
        for value in ["NaN", "Infinity", "-Infinity"]:
            with self.subTest(value=value):
                order = deepcopy(self.order)
                order["total_amount"] = value

                with self.assertRaises(ValueError):
                    validate_orders([order])

    def test_09_missing_required_fields(self):
        for field in ["id", "currency", "total_amount"]:
            with self.subTest(field=field):
                order = deepcopy(self.order)
                del order[field]

                with self.assertRaises(ValueError):
                    validate_orders([order])

    def test_10_original_data_unchanged(self):
        data = [self.order]
        original_data = deepcopy(data)

        validate_orders(data)

        self.assertEqual(data, original_data)

if __name__ == "__main__":
    unittest.main()