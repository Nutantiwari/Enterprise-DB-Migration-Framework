import hashlib
import json
import logging
import os
from datetime import datetime
import pandas as pd
from sqlalchemy import create_engine, text

os.makedirs("/opt/airflow/logs", exist_ok=True)
os.makedirs("/opt/airflow/reports", exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.FileHandler("/opt/airflow/logs/migration.log"),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

MYSQL_URL = "mysql+pymysql://mig_user:mig_pass@mysql_source:3306/source_db"
PG_URL = "postgresql+psycopg2://mig_user:mig_pass@postgres_target:5432/target_db"
STATE_FILE = "/opt/airflow/reports/watermark_state.json"

SCHEMA_MAPPING = {
    "customer_id": "int64",
    "full_name": "string",
    "email": "string",
    "is_active": "bool",
    "balance": "float64",
    "updated_at": "datetime64[ns]"
}


def compute_checksum(df: pd.DataFrame) -> str:
    """Compute deterministic MD5 checksum across sorted rows."""
    sorted_df = df.sort_values(by="customer_id").reset_index(drop=True).copy()
    sorted_df["updated_at"] = pd.to_datetime(sorted_df["updated_at"]).dt.strftime("%Y-%m-%d %H:%M:%S")
    sorted_df["balance"] = sorted_df["balance"].astype(float).map(lambda x: f"{x:.2f}")
    payload = sorted_df.to_csv(index=False)
    return hashlib.md5(payload.encode("utf-8")).hexdigest()


def apply_schema_mapping(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df["customer_id"] = df["customer_id"].astype("int64")
    df["full_name"] = df["full_name"].astype(str).str.strip()
    df["email"] = df["email"].astype(str).str.strip().str.lower()
    df["is_active"] = df["is_active"].astype(bool)
    df["balance"] = df["balance"].astype(float).round(2)
    df["updated_at"] = pd.to_datetime(df["updated_at"])
    return df


def run_migration(mode: str = "full"):
    mysql_engine = create_engine(MYSQL_URL)
    pg_engine = create_engine(PG_URL)

    if mode == "incremental" and os.path.exists(STATE_FILE):
        with open(STATE_FILE, "r", encoding="utf-8") as f:
            last_wm = json.load(f).get("last_updated_at", "1970-01-01 00:00:00")
        query = f"SELECT * FROM customers WHERE updated_at > '{last_wm}' ORDER BY customer_id"
        logger.info(f"Running INCREMENTAL load for updated_at > {last_wm}")
    else:
        mode = "full"
        query = "SELECT * FROM customers ORDER BY customer_id"
        logger.info("Running FULL load from MySQL source")

    df_extract = pd.read_sql(query, mysql_engine)
    if not df_extract.empty:
        df_extract = apply_schema_mapping(df_extract)
        with pg_engine.begin() as conn:
            if mode == "full":
                conn.execute(text("TRUNCATE TABLE customers;"))
                df_extract.to_sql("customers", conn, if_exists="append", index=False)
            else:
                for _, row in df_extract.iterrows():
                    conn.execute(
                        text("""
                            INSERT INTO customers (customer_id, full_name, email, is_active, balance, updated_at)
                            VALUES (:customer_id, :full_name, :email, :is_active, :balance, :updated_at)
                            ON CONFLICT (customer_id) DO UPDATE SET
                                full_name = EXCLUDED.full_name,
                                email = EXCLUDED.email,
                                is_active = EXCLUDED.is_active,
                                balance = EXCLUDED.balance,
                                updated_at = EXCLUDED.updated_at;
                        """),
                        row.to_dict()
                    )
        max_ts = df_extract["updated_at"].max().strftime("%Y-%m-%d %H:%M:%S")
        with open(STATE_FILE, "w", encoding="utf-8") as f:
            json.dump({"last_updated_at": max_ts}, f, indent=2)
    else:
        logger.info("No new/updated records found for incremental load.")

    return mode


def run_reconciliation(mode: str = "full"):
    mysql_engine = create_engine(MYSQL_URL)
    pg_engine = create_engine(PG_URL)

    src_df = apply_schema_mapping(pd.read_sql("SELECT * FROM customers ORDER BY customer_id", mysql_engine))
    tgt_df = apply_schema_mapping(pd.read_sql("SELECT * FROM customers ORDER BY customer_id", pg_engine))

    src_count = len(src_df)
    tgt_count = len(tgt_df)

    src_ids = set(src_df["customer_id"])
    tgt_ids = set(tgt_df["customer_id"])
    missing_ids = sorted(list(src_ids - tgt_ids))

    merged = src_df.merge(tgt_df, on="customer_id", suffixes=("_src", "_tgt"), how="inner")
    mismatched_rows = merged[
        (merged["full_name_src"] != merged["full_name_tgt"]) |
        (merged["email_src"] != merged["email_tgt"]) |
        (merged["is_active_src"] != merged["is_active_tgt"]) |
        (merged["balance_src"] != merged["balance_tgt"])
    ]

    src_checksum = compute_checksum(src_df)
    tgt_checksum = compute_checksum(tgt_df)
    checksum_matched = (src_checksum == tgt_checksum)
    status = "SUCCESS" if (src_count == tgt_count and len(missing_ids) == 0 and len(mismatched_rows) == 0 and checksum_matched) else "MISMATCH"

    report_path = f"/opt/airflow/reports/reconciliation_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
    report_df = pd.DataFrame([{
        "table_name": "customers",
        "migration_mode": mode,
        "source_count": src_count,
        "target_count": tgt_count,
        "missing_records": len(missing_ids),
        "mismatched_records": len(mismatched_rows),
        "source_checksum": src_checksum,
        "target_checksum": tgt_checksum,
        "checksum_matched": checksum_matched,
        "status": status
    }])
    report_df.to_csv(report_path, index=False)

    with pg_engine.begin() as conn:
        conn.execute(
            text("""
                INSERT INTO migration_audit_logs
                (table_name, migration_mode, source_count, target_count, missing_records, mismatched_records, checksum_matched, status)
                VALUES (:table_name, :migration_mode, :source_count, :target_count, :missing_records, :mismatched_records, :checksum_matched, :status)
            """),
            {
                "table_name": "customers",
                "migration_mode": mode,
                "source_count": src_count,
                "target_count": tgt_count,
                "missing_records": len(missing_ids),
                "mismatched_records": len(mismatched_rows),
                "checksum_matched": checksum_matched,
                "status": status
            }
        )

    logger.info(f"Reconciliation completed | status={status} | src={src_count} | tgt={tgt_count} | checksum_match={checksum_matched}")
    logger.info(f"Validation report saved to {report_path}")


if __name__ == "__main__":
    current_mode = run_migration("full")
    run_reconciliation(current_mode)
