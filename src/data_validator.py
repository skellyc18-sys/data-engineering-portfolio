from decimal import Decimal, InvalidOperation

def validate_orders(data) -> None:
    # Your implementation
    if not isinstance(data, list):
        raise ValueError(f"Data must be a list")
    for order in data:
        if not isinstance(order, dict):
            raise ValueError(f"Order must be a dictionary")
        order_id = order.get("id")
        if not (isinstance(order_id, str) and order_id.strip()):
            raise ValueError(f"id could not be empty")
        currency = order.get("currency")
        if not (isinstance(currency, str) and currency.isascii() and len(currency) == 3 and currency.isupper() and currency.isalpha()):
            raise ValueError(f"Invalid currency")
        try:
            amount = Decimal(order.get("total_amount"))
        except (InvalidOperation, TypeError, ValueError):
            raise ValueError("Amount type invalid")
        if not amount.is_finite():
            raise ValueError(f"Invalid amount")