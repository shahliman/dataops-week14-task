import io
import os
import boto3
import pandas as pd
from sqlalchemy import create_engine


def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.getenv("RUSTFS_ENDPOINT", "http://rustfs:9000"),
        aws_access_key_id=os.getenv("RUSTFS_ACCESS_KEY", "dataops"),
        aws_secret_access_key=os.getenv("RUSTFS_SECRET_KEY", "Ankara06"),
    )


def main():
    bucket = os.getenv("RUSTFS_BUCKET", "dataops-bronze")
    key = os.getenv("RUSTFS_KEY", "raw/dirty_store_transactions.csv")

    s3 = get_s3_client()
    obj = s3.get_object(Bucket=bucket, Key=key)
    df = pd.read_csv(io.BytesIO(obj["Body"].read()), dtype=str)

    # 1. Temel temizlik ve tekrar kayıtların kaldırılması
    df = df.apply(lambda col: col.str.strip() if col.dtype == "object" else col)
    df = df.dropna(how="all").drop_duplicates().copy()

    # 2. Konum ve kategori alanlarının temizlenmesi
    df["STORE_LOCATION"] = (
        df["STORE_LOCATION"]
        .str.replace(r"[*()+#'&!\"$%]", "", regex=True)
        .str.replace(r"\s+", " ", regex=True)
        .str.strip()
    )
    df["STORE_ID"] = df["STORE_ID"].str.upper()
    df["PRODUCT_CATEGORY"] = df["PRODUCT_CATEGORY"].str.title()

    # 3. Sayısal ve tarih dönüşümleri
    for col in ["MRP", "CP", "DISCOUNT", "SP"]:
        df[col] = pd.to_numeric(
            df[col].str.replace(r"[$,]", "", regex=True).str.strip(),
            errors="coerce",
        )

    df["Date"] = pd.to_datetime(df["Date"], errors="coerce").dt.date

    # Kritik alanlarda bozuk tip/eksik varsa temizle ve tekrar kontrol et
    df = df.dropna(subset=["STORE_ID", "PRODUCT_ID", "MRP", "CP", "DISCOUNT", "SP", "Date"])
    df = df.drop_duplicates()

    # 4. PostgreSQL traindb -> public.clean_data_transactions (Full Load)
    pg_url = os.getenv(
        "PG_URL",
        "postgresql+psycopg2://airflow:airflow@postgres:5432/traindb",
    )
    engine = create_engine(pg_url)
    df.to_sql(
        name="clean_data_transactions",
        schema="public",
        con=engine,
        if_exists="replace",
        index=False,
    )
    print(f"Loaded {len(df)} clean rows into public.clean_data_transactions")


if __name__ == "__main__":
    main()

