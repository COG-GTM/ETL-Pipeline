from io import StringIO

import numpy as np
import psycopg2
import pandas as pd

TEXT_COLUMNS = ['vin', 'model', 'dealership_name', 'region', 'buyer_name', 'service_type']
NULLABLE_TEXT_COLUMNS = ['buyer_name']
NUMERIC_COLUMNS = ['sale_price', 'service_cost']
DATE_COLUMNS = ['sale_date', 'service_date']


def connect_to_postgres(dbname, host, port, user, password):
    """Connects to a local or remote PostgreSQL database"""
    conn = psycopg2.connect(
        dbname=dbname,
        host=host,
        port=port,
        user=user,
        password=password
    )
    print("✅ Connected to PostgreSQL")
    return conn


def extract_vehicle_sales_data(dbname, host, port, user, password):
    """
    Extract and transform vehicle sales and service data.
    - Joins vehicles, dealerships, sales_transactions, and service_records
    - Replaces null service type/cost with defaults
    - Computes total sales revenue per transaction
    - Formats dates as datetime
    """
    conn = connect_to_postgres(dbname, host, port, user, password)

    query = """
    SELECT
        v.vin,
        v.model,
        v.year,
        d.name AS dealership_name,
        d.region,
        s.sale_date,
        s.sale_price,
        s.buyer_name,
        COALESCE(sr.service_date, NULL) AS service_date,
        COALESCE(sr.service_type, 'Unknown') AS service_type,
        COALESCE(sr.service_cost, 0) AS service_cost
    FROM vehicles v
    JOIN dealerships d ON v.dealership_id = d.id
    LEFT JOIN sales_transactions s ON v.vin = s.vin
    LEFT JOIN service_records sr ON v.vin = sr.vin
    """

    df = read_query_via_copy(conn, query)

    # Convert dates to datetime objects
    df['sale_date'] = pd.to_datetime(df['sale_date'], errors='coerce')
    df['service_date'] = pd.to_datetime(df['service_date'], errors='coerce')

    print("🔍 Extracted rows:", df.shape[0])
    return df


def read_query_via_copy(conn, query):
    """
    Stream the query result with COPY ... TO STDOUT (CSV) and parse it with
    pandas' C reader instead of building one Python object per value through
    the cursor. Returns the same frame pd.read_sql(query, conn) would:
    exact strings (NULL kept apart from ''), psycopg2 date objects for DATE
    columns and float64 for NUMERIC columns. NULL arrives as '' in the
    numeric and date columns, which never hold '' otherwise.
    """
    null_flags = [f"{col}_is_null" for col in NULLABLE_TEXT_COLUMNS]
    flag_sql = "".join(
        f", q.{col} IS NULL AS {flag}" for col, flag in zip(NULLABLE_TEXT_COLUMNS, null_flags)
    )
    copy_sql = f"COPY (SELECT q.*{flag_sql} FROM ({query}) q) TO STDOUT WITH (FORMAT csv, HEADER)"

    buffer = StringIO()
    with conn.cursor() as cur:
        cur.copy_expert(copy_sql, buffer)
        buffer.seek(0)
        dtypes = {col: str for col in TEXT_COLUMNS + NUMERIC_COLUMNS + DATE_COLUMNS + null_flags}
        df = pd.read_csv(buffer, dtype=dtypes, keep_default_na=False, na_filter=False)

        for col, flag in zip(NULLABLE_TEXT_COLUMNS, null_flags):
            df[col] = df[col].where(df.pop(flag) != 't', None)
        for col in TEXT_COLUMNS:
            if df[col].isna().all():
                df[col] = _all_null(df[col])
        for col in NUMERIC_COLUMNS:
            df[col] = _convert_distinct(df[col], lambda v: float(v) if v else np.nan, 'float64')
        for col in DATE_COLUMNS:
            df[col] = _convert_distinct(
                df[col], lambda v: psycopg2.extensions.DATE(v, cur) if v else None, object
            )
    return df


def _convert_distinct(column, convert, dtype):
    """
    Convert each distinct raw value once and broadcast the results back to
    every row.
    """
    if not (column != '').any():
        return _all_null(column)
    codes, uniques = pd.factorize(column)
    converted = np.array([convert(v) for v in uniques], dtype=dtype)
    return pd.Series(converted[codes], index=column.index, dtype=dtype)


def _all_null(column):
    """A column with no non-NULL value is object of None, as pd.read_sql leaves it."""
    return pd.Series([None] * len(column), index=column.index, dtype=object)
