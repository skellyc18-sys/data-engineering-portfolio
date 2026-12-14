import psycopg
from decimal import Decimal


def register_financial_batch_metrics(
        connection: psycopg.Connection,
        batch_id: str,
        currency: str,
        input_total_amount: Decimal | None,
        input_total_fee: Decimal | None
) -> None:

    with connection.cursor() as cursor:
        cursor.execute("""
            INSERT INTO financial_batch_metrics (
                batch_id,
                currency,
                input_total_amount,
                input_total_fee
            )
            VALUES (%s, %s, %s, %s)
        """, (
            batch_id,
            currency,
            input_total_amount,
            input_total_fee
        ))

def register_financial_run_metrics(
        connection: psycopg.Connection,
        run_id: str,
        currency: str,
        input_total_amount: Decimal | None,
        input_total_fee: Decimal | None
) -> None:

    with connection.cursor() as cursor:
        cursor.execute("""
            INSERT INTO financial_run_metrics (
                run_id,
                currency,
                input_total_amount,
                input_total_fee
            )
            VALUES (%s, %s, %s, %s)
        """, (
            run_id,
            currency,
            input_total_amount,
            input_total_fee
        ))

def update_financial_batch_metrics(
        connection: psycopg.Connection,
        batch_id: str,
        currency: str,
        output_total_amount: Decimal | None,
        output_total_fee: Decimal | None
) -> None:

    with connection.cursor() as cursor:
        cursor.execute("""
            UPDATE financial_batch_metrics
            SET
                output_total_amount = %s,
                output_total_fee = %s
            WHERE batch_id = %s
                AND currency = %s
        """, (
            output_total_amount,
            output_total_fee,
            batch_id,
            currency
        ))

        if cursor.rowcount == 0:
            raise ValueError(
                f"Financial batch metrics not found: {batch_id}, {currency}"
            )

def update_financial_run_metrics(
        connection: psycopg.Connection,
        run_id: str,
        currency: str,
        output_total_amount: Decimal | None,
        output_total_fee: Decimal | None
) -> None:

    with connection.cursor() as cursor:
        cursor.execute("""
            UPDATE financial_run_metrics
            SET
                output_total_amount = %s,
                output_total_fee = %s
            WHERE run_id = %s
                AND currency = %s
        """, (
            output_total_amount,
            output_total_fee,
            run_id,
            currency
        ))

        if cursor.rowcount == 0:
            raise ValueError(
                f"Financial run metrics not found: {run_id}, {currency}"
            )