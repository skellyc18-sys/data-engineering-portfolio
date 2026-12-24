import os

from datetime import datetime, timezone, timedelta
from dotenv import load_dotenv

from src.retry_handler import fetch_with_retry

ORDERS_URL = "https://api.mercadopago.com/v1/orders"

def get_mercadopago_config():

    load_dotenv(".env")

    access_token = os.getenv(
        "MERCADOPAGO_TEST_ACCESS_TOKEN"
    )

    if not access_token:
        raise ValueError(
            "Missing MERCADOPAGO_TEST_ACCESS_TOKEN"
        )

    return {
        "access_token": access_token
    }


def build_headers(access_token: str) -> dict:

    return {
        "Authorization": f"Bearer {access_token}",
        "Accept": "application/json"
    }

def format_utc_datetime(value: datetime) -> str:

    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(
            "Datetime must contain timezone information"
        )

    return (
        value
        .astimezone(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )

def fetch_orders_page(
        access_token: str,
        begin_date: datetime,
        end_date: datetime,
        page: int = 1,
        page_size: int = 20
) -> dict:

    begin_utc = format_utc_datetime(begin_date)
    end_utc = format_utc_datetime(end_date)

    if begin_date >= end_date:
        raise ValueError(
            "begin_date must be earlier than end_date"
        )

    if end_date - begin_date > timedelta(days=30):
        raise ValueError(
            "Date window cannot exceed 30 days"
        )

    if page < 1:
        raise ValueError("Invalid page number")

    if not 1 <= page_size <= 100:
        raise ValueError("Invalid page size")

    headers = build_headers(access_token)

    params = {
        "begin_date": begin_utc,
        "end_date": end_utc,
        "page": page,
        "page_size": page_size,
        "sort_by": "created_date",
        "sort_order": "asc"
    }

    response = fetch_with_retry(
        ORDERS_URL,
        headers=headers,
        params=params
    )

    if not isinstance(response, dict):
        raise ValueError("Invalid API response")

    if not isinstance(response.get("data"), list):
        raise ValueError("Invalid orders data")

    if not isinstance(response.get("paging"), dict):
        raise ValueError("Invalid paging metadata")

    return response

def fetch_all_orders(
        access_token: str,
        begin_date: datetime,
        end_date: datetime,
        page_size: int = 20
) -> list[dict]:

    all_orders = []
    page = 1

    while True:

        response = fetch_orders_page(
            access_token,
            begin_date,
            end_date,
            page=page,
            page_size=page_size
        )

        orders = response["data"]
        paging = response["paging"]

        total_pages = int(paging["total_pages"])

        for order in orders:
            try:
                created_at = datetime.fromisoformat(order["created_date"])
            except (KeyError, TypeError, ValueError):
                raise ValueError("Invalid order creation date") from None

            if created_at.tzinfo is None or created_at.utcoffset() is None:
                raise ValueError("Order creation date must contain timezone information")

            if (
                begin_date.astimezone(timezone.utc)
                <= created_at.astimezone(timezone.utc)
                < end_date.astimezone(timezone.utc)
            ):
                all_orders.append(order)

        if page >= total_pages:
            break

        if not orders:
            raise ValueError(
                f"Unexpected empty page: {page}"
            )

        page += 1

    return all_orders

if __name__ == "__main__":

    config = get_mercadopago_config()

    begin_date = datetime(
        2026, 12, 10,
        tzinfo=timezone.utc
    )

    end_date = datetime(
        2026, 12, 11,
        tzinfo=timezone.utc
    )

    orders = fetch_all_orders(
        config["access_token"],
        begin_date,
        end_date,
        page_size=20
    )

    print(f"Total orders retrieved: {len(orders)}")

    for order in orders:
        print({
            "id": order.get("id"),
            "created_date": order.get("created_date"),
            "status": order.get("status"),
            "total_amount": order.get("total_amount"),
            "currency": order.get("currency")
        })