
import os

import boto3
import pandas as pd

from sqlalchemy import create_engine, Date, Numeric, Text
from sqlalchemy.engine import URL


def extract():
    s3 = boto3.client("s3", endpoint_url="http://rustfs:9000", aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"]
    )

    response = s3.get_object(Bucket="dataops-bronze", Key="raw/dirty_store_transactions.csv")

    df = pd.read_csv(response["Body"], dtype=str)

    print(f"Extracted rows: {len(df)}")

    return df


def transform(df):
    df = df.copy()

    initial_count = len(df)

    # Normalize column names
    df.columns = df.columns.str.strip().str.lower()

    # Remove leading and trailing whitespace
    for col in df.columns:
        df[col] = df[col].str.strip()

    # Normalize store locations
    df["store_location"] = (df["store_location"].str.replace(r"[^a-zA-Z ]", "", regex=True).str.strip())

    # Normalize product IDs
    df["product_id"] = df["product_id"].str.extract(r"^([0-9]{8})[^0-9]*$", expand=False)

    # Convert monetary columns
    price_columns = ["mrp", "cp", "discount", "sp"]

    for col in price_columns:
        df[col] = pd.to_numeric(df[col].str.replace("$", "", regex=False), errors="coerce")

    # Convert date column
    df["date"] = pd.to_datetime(df["date"], format="%Y-%m-%d", errors="coerce").dt.date

    # Handle missing and invalid values
    df = df.replace(r"^\s*$", None, regex=True)
    df = df.dropna()

    invalid_count = initial_count - len(df)

    # Remove duplicates after normalization
    duplicate_count = df.duplicated().sum()
    df = df.drop_duplicates().reset_index(drop=True)

    print(f"Invalid or missing rows removed: {invalid_count}")
    print(f"Duplicate rows removed: {duplicate_count}")
    print(f"Clean rows: {len(df)}")

    if df.empty:
        raise ValueError("Cleaning produced an empty dataset")

    print("\n--- CLEAN DATA SAMPLE ---")
    print(df.head(10).to_string(index=False))

    return df


def load(df):
    url = URL.create(
        drivername="postgresql+psycopg2",
        username=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        host="postgres",
        port=5432,
        database="traindb"
    )

    engine = create_engine(url)

    try:
        with engine.begin() as conn:
            df.to_sql(
                name="clean_data_transactions",
                con=conn,
                schema="public",
                if_exists="replace",
                index=False,
                chunksize=1000,
                dtype={
                    "store_id": Text(),
                    "store_location": Text(),
                    "product_category": Text(),
                    "product_id": Text(),
                    "mrp": Numeric(12, 2),
                    "cp": Numeric(12, 2),
                    "discount": Numeric(12, 2),
                    "sp": Numeric(12, 2),
                    "date": Date()
                }
            )

        print(f"Successfully loaded {len(df)} rows into PostgreSQL")

    finally:
        engine.dispose()


def main():
    raw_df = extract()
    clean_df = transform(raw_df)
    load(clean_df)


if __name__ == "__main__":
    main()
