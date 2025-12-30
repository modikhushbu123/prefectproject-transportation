from prefect import flow, task
import pandas as pd
from sqlalchemy import create_engine, text, inspect
import os
import hashlib
import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.base import MIMEBase
from email.mime.text import MIMEText
from email import encoders

# -----------------------------
# DATABASE CONFIG
# -----------------------------
DB_USER = "root"
DB_PASS = "root"
DB_HOST = "localhost"
DB_NAME = "transportation"

engine = create_engine(f"mysql+pymysql://{DB_USER}:{DB_PASS}@{DB_HOST}/{DB_NAME}")

# -----------------------------
# PATH CONFIG (WINDOWS SAFE)
# -----------------------------
BASE_DIR = r"C:\Users\modik\prefectproject_transportation"
DATA_DIR = os.path.join(BASE_DIR, "data")
MERGED_FILE_PATH = os.path.join(DATA_DIR, "merged_transportation.csv")

# -----------------------------
# EMAIL TASK
# -----------------------------
@task
def send_email_with_attachments(
    smtp_server: str,
    smtp_port: int,
    sender_email: str,
    sender_password: str,
    to_emails: list,
    subject: str,
    body: str,
    attachment_paths: list
):
    msg = MIMEMultipart()
    msg['From'] = sender_email
    msg['To'] = ", ".join(to_emails)
    msg['Subject'] = subject
    msg.attach(MIMEText(body, 'plain'))

    for path in attachment_paths:
        if not os.path.isfile(path):
            print(f"[WARN] Attachment not found: {path}")
            continue
        with open(path, 'rb') as f:
            part = MIMEBase('application', 'octet-stream')
            part.set_payload(f.read())
            encoders.encode_base64(part)
            part.add_header('Content-Disposition', f'attachment; filename={os.path.basename(path)}')
            msg.attach(part)

    try:
        with smtplib.SMTP_SSL(smtp_server, smtp_port) as server:
            server.login(sender_email, sender_password)
            server.sendmail(sender_email, to_emails, msg.as_string())
        print(f"[OK] Email sent successfully to {to_emails}")
    except Exception as e:
        print(f"[ERROR] Failed to send email: {e}")

# -----------------------------
# HELPERS
# -----------------------------
def compute_row_hash(df: pd.DataFrame) -> pd.Series:
    df2 = df.copy().fillna("")
    df2 = df2.reindex(sorted(df2.columns), axis=1)

    def row_md5(row):
        s = "||".join(map(str, row.values))
        return hashlib.md5(s.encode("utf-8")).hexdigest()

    return df2.apply(row_md5, axis=1)

def ensure_row_hash_column(table_name: str):
    insp = inspect(engine)
    if not insp.has_table(table_name):
        return
    cols = [c["name"] for c in insp.get_columns(table_name)]
    if "row_hash" not in cols:
        with engine.begin() as conn:
            conn.execute(text(f"ALTER TABLE {table_name} ADD COLUMN row_hash VARCHAR(32) NULL"))
        print(f"[OK] Added row_hash column to {table_name}")

def backfill_row_hash(table_name: str):
    insp = inspect(engine)
    if not insp.has_table(table_name):
        return
    cols = [c["name"] for c in insp.get_columns(table_name)]
    if "row_hash" not in cols:
        return

    df_existing = pd.read_sql(f"SELECT * FROM {table_name}", engine)
    if df_existing.empty or "row_hash" not in df_existing.columns:
        return

    null_mask = df_existing["row_hash"].isna() | (df_existing["row_hash"] == "")
    if not null_mask.any():
        return

    df_null = df_existing.loc[null_mask].drop(columns=["row_hash"], errors="ignore")
    hashes = compute_row_hash(df_null)
    df_existing.loc[null_mask, "row_hash"] = hashes.values

    with engine.begin() as conn:
        conn.execute(text(f"TRUNCATE TABLE {table_name}"))
    df_existing.to_sql(table_name, engine, if_exists="append", index=False)
    print(f"[OK] Backfilled row_hash for existing rows in {table_name}")

# -----------------------------
# TASKS
# -----------------------------
@task
def read_csv(file_path: str) -> pd.DataFrame:
    if not os.path.isfile(file_path):
        print(f"[WARN] CSV file not found: {file_path}")
        return pd.DataFrame()
    df = pd.read_csv(file_path)
    return df.dropna(how="all")

@task
def normalize_dates(df: pd.DataFrame, table_name: str) -> pd.DataFrame:
    df = df.copy()
    if table_name == "maintenance" and "maintenance_date" in df.columns:
        df["maintenance_date"] = pd.to_datetime(df["maintenance_date"], errors="coerce").dt.strftime("%Y-%m-%d")
    if table_name == "trips" and "trip_date" in df.columns:
        df["trip_date"] = pd.to_datetime(df["trip_date"], errors="coerce").dt.strftime("%Y-%m-%d")
    return df

@task
def load_to_sql(df: pd.DataFrame, table_name: str, primary_key: str = None):
    df = df.dropna(how="all")
    df = normalize_dates(df, table_name)

    if df.empty:
        print(f"[OK] No new records to load into {table_name}")
        return

    # Drop duplicates and filter existing rows
    if primary_key and primary_key in df.columns:
        df = df.dropna(subset=[primary_key]).drop_duplicates(subset=[primary_key])
        insp = inspect(engine)
        if insp.has_table(table_name):
            existing_keys = pd.read_sql(f"SELECT {primary_key} FROM {table_name}", engine)
            df = df[~df[primary_key].isin(existing_keys[primary_key])]
    else:
        df = df.drop_duplicates()
        ensure_row_hash_column(table_name)
        backfill_row_hash(table_name)
        df["row_hash"] = compute_row_hash(df)
        insp = inspect(engine)
        if insp.has_table(table_name):
            ensure_row_hash_column(table_name)
            try:
                existing_hashes = pd.read_sql(f"SELECT row_hash FROM {table_name}", engine)["row_hash"].dropna().tolist()
                df = df[~df["row_hash"].isin(existing_hashes)]
            except Exception:
                pass

    if not df.empty:
        df.to_sql(table_name, engine, if_exists="append", index=False)
        print(f"[OK] Loaded {len(df)} new records into {table_name}")
    else:
        print(f"[OK] No new records to load into {table_name}")

@task
def merge_csvs(file_paths: list) -> pd.DataFrame:
    if os.path.isfile(MERGED_FILE_PATH):
        print(f"[OK] Using existing merged file: {MERGED_FILE_PATH}")
        return pd.read_csv(MERGED_FILE_PATH)

    os.makedirs(os.path.dirname(MERGED_FILE_PATH), exist_ok=True)
    merged = []
    for file in file_paths:
        df = read_csv(file)
        if not df.empty:
            merged.append(df)
    if merged:
        merged_df = pd.concat(merged, ignore_index=True).drop_duplicates()
        merged_df.to_csv(MERGED_FILE_PATH, index=False)
        print(f"[OK] Merged file created at {MERGED_FILE_PATH}")
        return merged_df
    return pd.DataFrame()

@task
def create_maintenance_cost_view():
    query = """
    CREATE OR REPLACE VIEW maintenance_cost_summary AS
    SELECT maintenance_type, SUM(CAST(cost_usd AS DECIMAL(10,2))) AS total_cost_usd
    FROM maintenance
    WHERE maintenance_type IS NOT NULL
    GROUP BY maintenance_type
    ORDER BY total_cost_usd DESC;
    """
    with engine.begin() as conn:
        conn.execute(text(query))
    print("[OK] View 'maintenance_cost_summary' created successfully!")

@task
def create_vehicle_maintenance_view():
    query = """
    CREATE OR REPLACE VIEW maintenance_cost_by_vehicle AS
    SELECT m.vehicle_id, v.make, v.model, SUM(CAST(m.cost_usd AS DECIMAL(10,2))) AS total_maintenance_cost
    FROM maintenance m
    JOIN vehicles v ON m.vehicle_id = v.vehicle_id
    GROUP BY m.vehicle_id, v.make, v.model
    ORDER BY total_maintenance_cost DESC;
    """
    with engine.begin() as conn:
        conn.execute(text(query))
    print("[OK] View 'maintenance_cost_by_vehicle' created successfully!")

@task
def create_vehicle_type_capacity_summary():
    query = """
    CREATE OR REPLACE VIEW vehicle_type_capacity_summary AS
    SELECT vehicle_type, COUNT(vehicle_id) AS total_vehicles,
           SUM(capacity) AS total_capacity,
           AVG(capacity) AS avg_capacity,
           MIN(capacity) AS min_capacity,
           MAX(capacity) AS max_capacity
    FROM vehicles
    GROUP BY vehicle_type
    ORDER BY total_capacity DESC;
    """
    with engine.begin() as conn:
        conn.execute(text(query))
    print("[OK] View 'vehicle_type_capacity_summary' created successfully!")

@task
def export_view_to_csv(view_name: str, output_dir: str):
    os.makedirs(output_dir, exist_ok=True)
    query = f"SELECT * FROM {view_name}"
    df = pd.read_sql(query, engine)
    output_path = os.path.join(output_dir, f"{view_name}.csv")
    df.to_csv(output_path, index=False)
    print(f"[OK] View '{view_name}' exported to {output_path}")

# -----------------------------
# FLOW
# -----------------------------
@flow(name="transportation_flow")
def transportation_flow():
    tables = {
        "drivers": {"path": os.path.join(DATA_DIR, "drivers.csv"), "pk": "driver_id"},
        "vehicles": {"path": os.path.join(DATA_DIR, "vehicles.csv"), "pk": "vehicle_id"},
        "routes": {"path": os.path.join(DATA_DIR, "routes.csv"), "pk": "route_id"},
        "maintenance": {"path": os.path.join(DATA_DIR, "maintenance.csv"), "pk": "maintenance_id"},
        "trips": {"path": os.path.join(DATA_DIR, "trips.csv"), "pk": "trip_id"},
    }

    # Load tables
    for table, info in tables.items():
        df = read_csv(info["path"])
        if not df.empty:
            load_to_sql(df, table, primary_key=info["pk"])

    # Merge & load merged table
    merged_df = merge_csvs([info["path"] for info in tables.values()])
    if not merged_df.empty:
        load_to_sql(merged_df, "merged_transportation", primary_key=None)

    # Create SQL views
    create_maintenance_cost_view()
    create_vehicle_maintenance_view()
    create_vehicle_type_capacity_summary()

    # Export views to CSV
    view_csv_paths = [
        os.path.join(DATA_DIR, "maintenance_cost_summary.csv"),
        os.path.join(DATA_DIR, "maintenance_cost_by_vehicle.csv"),
        os.path.join(DATA_DIR, "vehicle_type_capacity_summary.csv")
    ]
    export_view_to_csv("maintenance_cost_summary", DATA_DIR)
    export_view_to_csv("maintenance_cost_by_vehicle", DATA_DIR)
    export_view_to_csv("vehicle_type_capacity_summary", DATA_DIR)

    # Send email
    send_email_with_attachments(
        smtp_server="smtp.gmail.com",
        smtp_port=465,
        sender_email="modikhushbu1992@gmail.com",
        sender_password="hfqkilgvkfctkzwr",
        to_emails=["modikhushbu1992@gmail.com"],
        subject="Transportation CSV Reports",
        body="Attached are the latest transportation CSV reports.",
        attachment_paths=view_csv_paths
    )

if __name__ == "__main__":
    transportation_flow()
