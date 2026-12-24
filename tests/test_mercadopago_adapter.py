import os
import unittest

from datetime import datetime, timezone, timedelta
from unittest.mock import patch

from src.mercadopago_adapter import (
    get_mercadopago_config,
    build_headers,
    format_utc_datetime,
    fetch_orders_page,
    fetch_all_orders
)


class TestMercadoPagoAdapter(unittest.TestCase):

    def setUp(self):
        self.access_token = "test_access_token"

        self.begin_date = datetime(
            2026, 12, 10, tzinfo=timezone.utc
        )

        self.end_date = datetime(
            2026, 12, 11, tzinfo=timezone.utc
        )

        self.params = {
            "access_token": self.access_token,
            "begin_date": self.begin_date,
            "end_date": self.end_date
        }

        self.mock_fetch = self.start_mock("fetch_with_retry")
        self.mock_dotenv = self.start_mock("load_dotenv")

    def start_mock(self, name, **kwargs):
        patcher = patch(
            f"src.mercadopago_adapter.{name}",
            **kwargs
        )

        self.addCleanup(patcher.stop)
        return patcher.start()

    def make_order(self, order_id, created_date=None):
        return {
            "id": order_id,
            "created_date": (
                created_date or "2026-12-10T12:00:00.000Z"
            ),
            "total_amount": "1000.00",
            "currency": "MXN"
        }

    def make_page(self, orders, total_pages):
        return {
            "data": orders,
            "paging": {
                "total_pages": str(total_pages)
            }
        }

    def test_01_get_config(self):
        with patch.dict(
            os.environ,
            {"MERCADOPAGO_TEST_ACCESS_TOKEN": self.access_token},
            clear=True
        ):
            config = get_mercadopago_config()

        self.assertEqual(
            config["access_token"],
            self.access_token
        )

        self.mock_dotenv.assert_called_once_with(".env")

    def test_02_missing_access_token(self):
        with patch.dict(os.environ, {}, clear=True):
            with self.assertRaises(ValueError):
                get_mercadopago_config()

    def test_03_build_headers(self):
        headers = build_headers(self.access_token)

        self.assertEqual(
            headers,
            {
                "Authorization": "Bearer test_access_token",
                "Accept": "application/json"
            }
        )

    def test_04_utc_datetime_conversion(self):
        value = datetime(
            2026, 12, 10, 18, 30,
            tzinfo=timezone(timedelta(hours=-6))
        )

        self.assertEqual(
            format_utc_datetime(value),
            "2026-12-11T00:30:00.000Z"
        )

    def test_05_naive_datetime(self):
        with self.assertRaises(ValueError):
            format_utc_datetime(
                datetime(2026, 12, 10)
            )

    def test_06_fetch_orders_page(self):
        response = self.make_page(
            [self.make_order("ORD001")],
            total_pages=1
        )

        self.mock_fetch.return_value = response

        result = fetch_orders_page(
            **self.params,
            page=1,
            page_size=20
        )

        self.mock_fetch.assert_called_once_with(
            "https://api.mercadopago.com/v1/orders",
            headers={
                "Authorization": "Bearer test_access_token",
                "Accept": "application/json"
            },
            params={
                "begin_date": "2026-12-10T00:00:00.000Z",
                "end_date": "2026-12-11T00:00:00.000Z",
                "page": 1,
                "page_size": 20,
                "sort_by": "created_date",
                "sort_order": "asc"
            }
        )

        self.assertEqual(result, response)

    def test_07_invalid_extraction_windows(self):
        invalid_windows = [
            (
                self.end_date,
                self.begin_date
            ),
            (
                self.begin_date,
                self.begin_date
            ),
            (
                self.begin_date,
                self.begin_date + timedelta(days=31)
            )
        ]

        for begin_date, end_date in invalid_windows:
            with self.subTest(
                begin_date=begin_date,
                end_date=end_date
            ):
                with self.assertRaises(ValueError):
                    fetch_orders_page(
                        access_token=self.access_token,
                        begin_date=begin_date,
                        end_date=end_date
                    )

        self.mock_fetch.assert_not_called()

    def test_08_invalid_pagination(self):
        invalid_values = [
            {"page": 0},
            {"page": -1},
            {"page_size": 0},
            {"page_size": 101}
        ]

        for values in invalid_values:
            with self.subTest(values=values):
                with self.assertRaises(ValueError):
                    fetch_orders_page(
                        **self.params,
                        **values
                    )

        self.mock_fetch.assert_not_called()

    def test_09_invalid_api_response(self):
        responses = [
            [],
            {},
            {"data": {}, "paging": {}},
            {"data": [], "paging": None}
        ]

        for response in responses:
            with self.subTest(response=response):
                self.mock_fetch.return_value = response

                with self.assertRaises(ValueError):
                    fetch_orders_page(**self.params)

    def test_10_multiple_pages(self):
        order_1 = self.make_order("ORD001")
        order_2 = self.make_order("ORD002")
        order_3 = self.make_order("ORD003")

        self.mock_fetch.side_effect = [
            self.make_page([order_1], total_pages=3),
            self.make_page([order_2], total_pages=3),
            self.make_page([order_3], total_pages=3)
        ]

        result = fetch_all_orders(
            **self.params,
            page_size=1
        )

        self.assertEqual(
            result,
            [order_1, order_2, order_3]
        )

        requested_pages = [
            c.kwargs["params"]["page"]
            for c in self.mock_fetch.call_args_list
        ]

        self.assertEqual(requested_pages, [1, 2, 3])

    def test_11_empty_extraction(self):
        self.mock_fetch.return_value = self.make_page(
            [],
            total_pages=0
        )

        result = fetch_all_orders(**self.params)

        self.assertEqual(result, [])
        self.mock_fetch.assert_called_once()

    def test_12_unexpected_empty_page(self):
        self.mock_fetch.return_value = self.make_page(
            [],
            total_pages=3
        )

        with self.assertRaises(ValueError):
            fetch_all_orders(**self.params)

        self.mock_fetch.assert_called_once()

    def test_13_half_open_extraction_window(self):
        before_window = self.make_order(
            "ORD001",
            "2026-12-09T23:59:59.999Z"
        )

        window_start = self.make_order(
            "ORD002",
            "2026-12-10T00:00:00.000Z"
        )

        inside_window = self.make_order(
            "ORD003",
            "2026-12-10T23:59:59.999Z"
        )

        window_end = self.make_order(
            "ORD004",
            "2026-12-11T00:00:00.000Z"
        )

        self.mock_fetch.return_value = self.make_page(
            [
                before_window,
                window_start,
                inside_window,
                window_end
            ],
            total_pages=1
        )

        result = fetch_all_orders(**self.params)

        self.assertEqual(
            result,
            [window_start, inside_window]
        )

    def test_14_invalid_order_creation_date(self):
        invalid_orders = [
            {"id": "ORD001"},
            self.make_order("ORD002", "INVALID"),
            self.make_order("ORD003", "2026-12-10T12:00:00")
        ]

        for order in invalid_orders:
            with self.subTest(order=order):
                self.mock_fetch.return_value = self.make_page(
                    [order],
                    total_pages=1
                )

                with self.assertRaises(ValueError):
                    fetch_all_orders(**self.params)

    def test_15_api_failure_propagation(self):
        self.mock_fetch.side_effect = RuntimeError(
            "API request failed"
        )

        with self.assertRaises(RuntimeError):
            fetch_all_orders(**self.params)


if __name__ == "__main__":
    unittest.main()