# Retry Handler
import requests
import time
import random


def fetch_with_retry(
    url,
    max_retries=5,
    base_delay=2,
    max_delay=60,
    *,
    headers=None,
    params=None,
    timeout=10
):

    request_kwargs = {"timeout": timeout}

    if headers is not None:
        request_kwargs["headers"] = headers

    if params is not None:
        request_kwargs["params"] = params

    attempts = 0

    while attempts <= max_retries:
        try:
            response = requests.get(
                url,
                **request_kwargs
            )

            status = response.status_code

            if status == 200:
                return response.json()

            elif status in [429, 500, 503]:
                last_error = status

            else:
                raise Exception(f"HTTP Error: {status}")

        except (requests.exceptions.ConnectionError,
                requests.exceptions.Timeout) as e:
            last_error = e

        if attempts < max_retries:
            delay = random.uniform(
                0,
                min(max_delay, base_delay * 2**attempts)
            )
            time.sleep(delay)

        attempts += 1

    raise Exception(f"Retry limit exhausted: {last_error}")