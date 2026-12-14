# Test Retry Handler
import unittest
from unittest.mock import Mock, patch, call

import requests
from src.retry_handler import fetch_with_retry


def make_response(status):
    response = Mock()
    response.status_code = status
    response.json.return_value = {"ok": True}
    return response

class TestRetryHandler(unittest.TestCase):
    def check_scenario(self, outcomes, expected_calls, expected_sleeps, error=None):
        with patch("src.retry_handler.requests.get", side_effect=outcomes) as mock_get, \
             patch("src.retry_handler.time.sleep") as mock_sleep, \
             patch("src.retry_handler.random.uniform", return_value=1.0) as mock_uniform:

            if error is None:
                result = fetch_with_retry("https://example.com")
                self.assertEqual(result, {"ok": True})
            else:
                with self.assertRaisesRegex(Exception, error):
                    fetch_with_retry("https://example.com")

            self.assertEqual(mock_get.call_count, expected_calls)
            self.assertEqual(mock_sleep.call_count, expected_sleeps)
            self.assertEqual(mock_uniform.call_args_list,
                             [call(0, min(60, 2 * 2**i)) for i in range(expected_sleeps)])
            self.assertEqual(mock_sleep.call_args_list,
                             [call(1.0)] * expected_sleeps)

    def test_01_success(self):
        self.check_scenario([make_response(200)], 1, 0)

    def test_02_retry_success(self):
        self.check_scenario([make_response(503), make_response(200)], 2, 1)

    def test_03_multiple_retries(self):
        self.check_scenario([make_response(429), make_response(500), make_response(200)], 3, 2)

    def test_04_permanent_error(self):
        self.check_scenario([make_response(403)], 1, 0, "HTTP Error: 403")

    def test_05_retry_exhaustion(self):
        self.check_scenario([make_response(503)] * 6, 6, 5, "Retry limit exhausted: 503")

    def test_06_connection_error(self):
        self.check_scenario([requests.exceptions.ConnectionError("Connection failed"),
                             make_response(200)], 2, 1)

    def test_07_timeout_exhaustion(self):
        self.check_scenario([requests.exceptions.Timeout("Timed out")] * 6,
                            6, 5, "Retry limit exhausted: Timed out")

    def test_08_retry_then_permanent_error(self):
        self.check_scenario([make_response(503), make_response(403)], 2, 1, "HTTP Error: 403")

    def test_09_custom_headers(self):
        headers = {
            "Authorization": "Bearer TEST_TOKEN"
        }

        with patch(
            "src.retry_handler.requests.get",
            return_value=make_response(200)
        ) as mock_get:

            result = fetch_with_retry(
                "https://example.com",
                headers=headers
            )

            self.assertEqual(result, {"ok": True})

            mock_get.assert_called_once_with(
                "https://example.com",
                headers=headers,
                timeout=10
            )

    def test_10_custom_params(self):
        params = {
            "limit": 50,
            "offset": 0
        }

        with patch(
            "src.retry_handler.requests.get",
            return_value=make_response(200)
        ) as mock_get:

            result = fetch_with_retry(
                "https://example.com",
                params=params,
                timeout=30
            )

            self.assertEqual(result, {"ok": True})

            mock_get.assert_called_once_with(
                "https://example.com",
                params=params,
                timeout=30
            )

    def test_11_authenticated_retry(self):
        headers = {
            "Authorization": "Bearer TEST_TOKEN"
        }

        params = {
            "limit": 50,
            "offset": 0
        }

        with patch(
            "src.retry_handler.requests.get",
            side_effect=[
                make_response(503),
                make_response(200)
            ]
        ) as mock_get, \
            patch("src.retry_handler.time.sleep") as mock_sleep, \
            patch(
                "src.retry_handler.random.uniform",
                return_value=1.0
            ) as mock_uniform:

            result = fetch_with_retry(
                "https://example.com",
                headers=headers,
                params=params,
                timeout=30
            )

            self.assertEqual(result, {"ok": True})

            expected_call = call(
                "https://example.com",
                headers=headers,
                params=params,
                timeout=30
            )

            self.assertEqual(
                mock_get.call_args_list,
                [expected_call, expected_call]
            )

            mock_sleep.assert_called_once_with(1.0)
            mock_uniform.assert_called_once_with(0, 2)

if __name__ == "__main__":
    unittest.main(verbosity=2)
