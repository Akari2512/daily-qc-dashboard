import argparse
import concurrent.futures
import glob
import json
import os
import re
import shutil
import sys
import time
from datetime import datetime
import duckdb
import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL
from sqlalchemy.exc import OperationalError

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace", line_buffering=True)
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8", errors="replace", line_buffering=True)

load_dotenv()


def load_db_credentials():
    """
    Scan and load database credentials from environment variables (.env).
    Supports:
      - Multi-account: DB_USER_1, DB_PASS_1, DB_USER_2, DB_PASS_2, ...
      - Single-account: DB_USER, DB_PASS
    Returns: List[dict] with format [{'user': ..., 'pass': ..., 'tag': ...}, ...]
    """
    credentials = []

    # 1. Scan numbered pairs: DB_USER_1, DB_PASS_1, DB_USER_2, ...
    user_pattern = re.compile(r"^DB_USER_(\d+)$", re.IGNORECASE)
    indexed_keys = []
    for key in os.environ:
        match = user_pattern.match(key.strip())
        if match:
            idx = int(match.group(1))
            indexed_keys.append((idx, key.strip()))

    indexed_keys.sort(key=lambda x: x[0])
    for idx, user_key in indexed_keys:
        user_val = os.getenv(user_key, "").strip()
        pass_key = f"DB_PASS_{idx}"
        pass_val = None
        for k, v in os.environ.items():
            if k.strip().lower() == pass_key.lower():
                pass_val = v.strip()
                break
        if pass_val is None:
            pass_val = os.getenv(pass_key, "").strip()

        if user_val and pass_val:
            # Skip default placeholder values
            if user_val.lower() not in ["yourusername", ""] and pass_val.lower() not in ["yourpassword", ""]:
                credentials.append({
                    "user": user_val,
                    "pass": pass_val,
                    "tag": f"DB_USER_{idx}"
                })

    # 2. Scan legacy single DB_USER / DB_PASS if present and not already added
    single_user = os.getenv("DB_USER", "").strip()
    single_pass = os.getenv("DB_PASS", "").strip()
    if single_user and single_pass:
        if single_user.lower() not in ["yourusername", ""] and single_pass.lower() not in ["yourpassword", ""]:
            if not any(c["user"] == single_user for c in credentials):
                credentials.append({
                    "user": single_user,
                    "pass": single_pass,
                    "tag": "DB_USER"
                })

    return credentials


def mask_username(username: str) -> str:
    """Shorten or mask username for clean and safe logging."""
    if not username:
        return ""
    if "@" in username:
        parts = username.split("@")
        return parts[0]
    return username[:6] + "..." if len(username) > 8 else username


DB_CREDENTIALS = load_db_credentials()
DEFAULT_DB_USER = DB_CREDENTIALS[0]["user"] if DB_CREDENTIALS else os.getenv("DB_USER")
DEFAULT_DB_PASS = DB_CREDENTIALS[0]["pass"] if DB_CREDENTIALS else os.getenv("DB_PASS")
CLIENTS_FILE = "clients.json"
SNAPSHOT_DIR = "snapshots"
STAGING_DIR = os.path.join(SNAPSHOT_DIR, "staging")
LATEST_CACHE_FILE = "qc_local_cache.duckdb"
QUERY_DIR = "queries"

CLIENTS_SELLER_DIR = "clients" if os.path.exists("clients") else "client"

MAX_RETENTION_DAYS = 7
MAX_SNAPSHOT_FILES = 10
CHUNK_SIZE = 1000
MAX_RETRIES = 5
RETRY_DELAY = 100

SQL_FILES = {
    "raw": "raw.sql",
    "api": "api.sql",
    "sales_sku": "sales_sku.sql",
    "traffic_sku": "traffic_sku.sql",
    "visitor_sku": "visitor_sku.sql",
    "sales_seller": "sales_seller.sql",
    "traffic_seller": "traffic_seller.sql",
    "visitor_seller": "visitor_seller.sql"
}


def load_clients():
    """Load client configuration list from clients.json"""
    if not os.path.exists(CLIENTS_FILE):
        raise FileNotFoundError(f"❌ File not found: {CLIENTS_FILE}.")
    with open(CLIENTS_FILE, "r", encoding="utf-8") as f:
        return json.load(f)


def get_seller_mapping_for_client(company_name):
    """Read active seller mapping file from clients/ directory and map to company - seller_used_id"""
    if not os.path.exists(CLIENTS_SELLER_DIR):
        return {}

    possible_paths = [
        os.path.join(CLIENTS_SELLER_DIR, f"{company_name}.csv"),
        os.path.join(CLIENTS_SELLER_DIR, f"{company_name.lower()}.csv"),
    ]

    csv_path = None
    for p in possible_paths:
        if os.path.exists(p):
            csv_path = p
            break

    if not csv_path:
        return {}

    try:
        df_sellers = pd.read_csv(csv_path)
        id_col = None
        for col in df_sellers.columns:
            if col.strip().lower() in ["seller_id", "company_seller_used_id", "seller_used_id", "seller"]:
                id_col = col
                break
        if id_col is None and len(df_sellers.columns) > 0:
            id_col = df_sellers.columns[0]

        name_col = None
        for col in df_sellers.columns:
            if col.strip().lower() in ["seller_name", "name", "shop_name", "store_name"]:
                name_col = col
                break

        mapping = {}
        prefix_pattern = f"{company_name} - "

        for _, row in df_sellers.iterrows():
            raw_id = str(row[id_col]).strip() if pd.notna(row[id_col]) else ""
            if not raw_id:
                continue
            # ✅ Đảm bảo định dạng chuẩn: company - seller_used_id
            full_id = raw_id if raw_id.startswith(prefix_pattern) else f"{company_name} - {raw_id}"
            name = str(row[name_col]).strip() if name_col and pd.notna(row[name_col]) else ""
            mapping[full_id] = name

        return mapping
    except Exception as e:
        print(f"⚠️ Error reading active sellers CSV file for {company_name}: {e}", flush=True)
        return {}


def apply_retention_policy(target_dir=SNAPSHOT_DIR):
    """Apply DuckDB snapshot retention policy (keep maximum MAX_RETENTION_DAYS days and MAX_SNAPSHOT_FILES files)."""
    if not os.path.exists(target_dir):
        return
    now_ts = time.time()
    files = sorted(glob.glob(os.path.join(target_dir, "qc_cache_*.duckdb")), key=os.path.getmtime)
    if not files:
        return

    remaining_files = []
    for fpath in files:
        age_days = (now_ts - os.path.getmtime(fpath)) / (24 * 3600)
        if age_days > MAX_RETENTION_DAYS:
            try:
                os.remove(fpath)
            except Exception as e:
                print(f"⚠️ Error deleting file {fpath}: {e}", flush=True)
        else:
            remaining_files.append(fpath)

    while len(remaining_files) > MAX_SNAPSHOT_FILES:
        oldest_fpath = remaining_files.pop(0)
        try:
            os.remove(oldest_fpath)
        except Exception as e:
            print(f"⚠️ Error deleting file {oldest_fpath}: {e}", flush=True)


def apply_staging_parquet_retention():
    """
    Clean up staging parquet files older than MAX_RETENTION_DAYS (7 days)
    to safely preserve history without exhausting disk storage.
    """
    if not os.path.exists(STAGING_DIR):
        return
    now_ts = time.time()
    for root, dirs, files in os.walk(STAGING_DIR):
        for f in files:
            if f.endswith(".parquet") or f.endswith(".tmp"):
                fpath = os.path.join(root, f)
                age_days = (now_ts - os.path.getmtime(fpath)) / (24 * 3600)
                if age_days > MAX_RETENTION_DAYS:
                    try:
                        os.remove(fpath)
                    except Exception as e:
                        print(f"⚠️ Error deleting old staging file {fpath}: {e}", flush=True)


def save_client_snapshot(company_name, df_client, timestamp_str=None):
    """Save a dedicated DuckDB snapshot for a single client and apply retention policy."""
    client_snapshot_dir = os.path.join(SNAPSHOT_DIR, company_name)
    os.makedirs(client_snapshot_dir, exist_ok=True)
    ts = timestamp_str or datetime.now().strftime("%Y%m%d_%H%M%S")
    snapshot_path = os.path.join(client_snapshot_dir, f"qc_cache_{ts}.duckdb")

    con = duckdb.connect(snapshot_path)
    con.execute("CREATE OR REPLACE TABLE qc_accuracy_daily AS SELECT * FROM df_client")
    con.close()

    apply_retention_policy(client_snapshot_dir)
    return snapshot_path


def create_client_engines(client_info, credentials):
    """
    Create a list of SQLAlchemy Engines from credential pool for a client.
    If client has custom db_user / db_pass, only use that custom configuration.
    Otherwise, create engine pool corresponding to credentials loaded from .env.
    """
    host = client_info["db_host"]
    port = client_info.get("db_port", 5432)
    dbname = client_info["db_name"]

    custom_user = client_info.get("db_user")
    custom_pass = client_info.get("db_pass")
    if custom_user and custom_pass:
        creds_to_use = [{"user": custom_user, "pass": custom_pass, "tag": "CLIENT_CONFIG"}]
    else:
        creds_to_use = credentials

    engines_info = []
    for cred in creds_to_use:
        connection_url = URL.create(
            drivername="postgresql+psycopg2",
            username=cred["user"],
            password=cred["pass"],
            host=host,
            port=int(port),
            database=dbname,
        )
        engine = create_engine(
            connection_url,
            connect_args={"connect_timeout": 15},
            pool_size=3,
            max_overflow=2,
            pool_pre_ping=True
        )
        engines_info.append({
            "engine": engine,
            "user": cred["user"],
            "user_masked": mask_username(cred["user"]),
            "tag": cred.get("tag", "DB_USER")
        })
    return engines_info


def execute_query_with_retry(engine_or_engines, sql_text, company_name, query_key):
    """
    Execute query with retry mechanism and automatic failover across session credentials.
    Supports:
      - 1 single SQLAlchemy Engine (backward compatible)
      - Or a list of dict engine info [{'engine': eng, 'user_masked': ..., 'tag': ...}]
    When encountering session limits / connection errors (OperationalError):
      1. Automatically switch immediately to next session credential in pool (instant failover).
      2. If all credentials in pool are busy, wait RETRY_DELAY seconds before retrying entire pool.
    """
    if isinstance(engine_or_engines, list):
        engines_pool = engine_or_engines
    elif hasattr(engine_or_engines, "connect"):
        engines_pool = [{"engine": engine_or_engines, "user_masked": "default", "tag": "SESSION"}]
    elif isinstance(engine_or_engines, dict) and "engine" in engine_or_engines:
        engines_pool = [engine_or_engines]
    else:
        raise ValueError("❌ Invalid engine_or_engines argument.")
    for attempt in range(1, MAX_RETRIES + 1):
        for eng_idx, eng_info in enumerate(engines_pool):
            current_engine = eng_info["engine"]
            tag = eng_info.get("tag", "SESSION")
            user_masked = eng_info.get("user_masked", "")
            try:
                chunks = []
                with current_engine.connect() as conn:
                    for chunk in pd.read_sql_query(
                            text(sql_text),
                            conn,
                            chunksize=CHUNK_SIZE
                    ):
                        chunks.append(chunk)
                if chunks:
                    return pd.concat(chunks, ignore_index=True)
                return pd.DataFrame()
            except OperationalError as db_err:
                has_next = (eng_idx < len(engines_pool) - 1)
                if has_next:
                    next_eng = engines_pool[eng_idx + 1]
                    print(
                        f"\n⚠️ [{company_name}] ({query_key}) Session {tag} ({user_masked}) busy/connection limit reached. "
                        f"Auto-switching session to {next_eng['tag']} ({next_eng.get('user_masked', '')})...",
                        flush=True
                    )
                    continue
                else:
                    print(
                        f"\n⚠️ [WARNING] [{company_name}] ({query_key}) All database sessions busy/reached connection quota (Attempt {attempt}/{MAX_RETRIES}):",
                        flush=True
                    )
                    print(f"   Details: {db_err}", flush=True)
                    print(f"   👉 Please disconnect manual connections (DBeaver, idle queries) if necessary!", flush=True)
                    if attempt == MAX_RETRIES:
                        raise db_err
                    print(f"   ⏳ Waiting {RETRY_DELAY} seconds before retrying entire session pool...", flush=True)
                    time.sleep(RETRY_DELAY)
    return pd.DataFrame()


def calculate_qc_status(row):
    """Evaluate QC status based on collected and benchmark raw values"""
    rv = row['raw_val']
    cv = row['collected_val']
    r_zero = pd.isna(rv) or rv <= 0
    c_zero = pd.isna(cv) or cv <= 0

    if r_zero and c_zero:
        return 'NO_DATA'
    elif (pd.isna(rv) or rv <= 0) and (not pd.isna(cv) and cv > 0):
        return 'HAS_DATA'
    elif (not pd.isna(rv) and rv > 0) and (pd.isna(cv) or cv <= 0):
        return 'HAS_DATA'
    elif not pd.isna(rv) and rv > 0 and not pd.isna(cv) and cv > 0:
        ratio = cv / rv
        if 0.95 <= ratio <= 1.05:
            return 'GOOD'
        else:
            return 'CRITICAL'
    return 'CRITICAL'


def fetch_single_client(company_name, client_info=None, credentials=None, client_idx=0, max_query_workers=None):
    """
    Extract QC data for a single client and save to staging Parquet file.
    Supports round-robin database credential sessions and parallel queries for optimal speed.
    DOES NOT overwrite old files: Each execution creates a new timestamped Parquet file in
    snapshots/staging/{company_name}/ to preserve historical snapshots.
    """
    if credentials is None:
        credentials = DB_CREDENTIALS
    if not credentials and (not DEFAULT_DB_USER or not DEFAULT_DB_PASS):
        raise ValueError(
            "❌ No valid database credentials found in .env file!\n"
            "   Please check .env for variables: DB_USER_1/DB_PASS_1, DB_USER_2/DB_PASS_2... or DB_USER/DB_PASS."
        )

    if not client_info:
        clients = load_clients()
        matched_idx = next(
            (i for i, c in enumerate(clients) if c["company_name"].strip().lower() == company_name.strip().lower()),
            -1
        )
        if matched_idx == -1:
            raise ValueError(f"❌ Client configuration not found for '{company_name}' in {CLIENTS_FILE}")
        client_info = clients[matched_idx]
        client_idx = matched_idx

    company_name = client_info["company_name"]

    print(f"\n🔄 Connecting Client: [{company_name}]...", flush=True)

    seller_mapping = get_seller_mapping_for_client(company_name)
    active_sellers = list(seller_mapping.keys())

    if active_sellers:
        print(f"  📌 Filter applied: {len(active_sellers)} active sellers from CSV", flush=True)
    else:
        print("  ℹ️ Active sellers CSV not found, retrieving all sellers.", flush=True)

    engines_info = create_client_engines(client_info, credentials)
    if not engines_info:
        raise ValueError(f"❌ Unable to initialize database engine for client [{company_name}]!")

    # Configure SQL query concurrency (default: min(len(SQL_FILES), len(engines)*2), minimum 2)
    query_concurrency = max_query_workers if max_query_workers else min(len(SQL_FILES), max(2, len(engines_info) * 2))
    active_sessions_str = ", ".join(f"{e['tag']}({e['user_masked']})" for e in engines_info)
    print(
        f"  ⚡ Active session pool [{active_sessions_str}] - Running {query_concurrency} concurrent queries",
        flush=True
    )

    try:
        dfs_dict = {}

        def _fetch_single_query(q_idx, key, filename):
            file_path = os.path.join(QUERY_DIR, filename)
            if not os.path.exists(file_path):
                raise FileNotFoundError(f"❌ Query file not found: {file_path}")

            with open(file_path, "r", encoding="utf-8") as f:
                sql_content = f.read()

            final_sql = sql_content.replace(":company_name", f"'{company_name}'")

            # Alternate engine by offset (client_idx + q_idx) to distribute load evenly across credentials
            assigned_idx = (client_idx + q_idx) % len(engines_info)
            primary_engine_info = engines_info[assigned_idx]

            # Prioritized engine pool (primary first, then others for immediate failover if busy)
            ordered_pool = [primary_engine_info] + [e for i, e in enumerate(engines_info) if i != assigned_idx]

            print(
                f"  📥 [{company_name}] Starting query [{key}] via session {primary_engine_info['tag']} ({primary_engine_info['user_masked']})...",
                flush=True
            )
            df = execute_query_with_retry(ordered_pool, final_sql, company_name, key)
            return key, df

        with concurrent.futures.ThreadPoolExecutor(max_workers=query_concurrency) as executor:
            future_to_key = {
                executor.submit(_fetch_single_query, idx, key, filename): key
                for idx, (key, filename) in enumerate(SQL_FILES.items())
            }
            for future in concurrent.futures.as_completed(future_to_key):
                key = future_to_key[future]
                try:
                    k, df_res = future.result()
                    dfs_dict[k] = df_res
                except Exception as query_exc:
                    print(f"❌ Error executing query [{key}] for Client [{company_name}]: {query_exc}", flush=True)
                    raise query_exc

        df_raw = dfs_dict.get("raw", pd.DataFrame())
        df_api = dfs_dict.get("api", pd.DataFrame())
        df_sales_sku = dfs_dict.get("sales_sku", pd.DataFrame())
        df_traffic_sku = dfs_dict.get("traffic_sku", pd.DataFrame())
        df_visitor_sku = dfs_dict.get("visitor_sku", pd.DataFrame())
        df_sales_seller = dfs_dict.get("sales_seller", pd.DataFrame())
        df_traffic_seller = dfs_dict.get("traffic_seller", pd.DataFrame())
        df_visitor_seller = dfs_dict.get("visitor_seller", pd.DataFrame())

        key_frames = [
            df_raw[['company_seller_used_id', 'day']] if not df_raw.empty else pd.DataFrame(
                columns=['company_seller_used_id', 'day']),
            df_api[['company_seller_used_id', 'day']] if not df_api.empty else pd.DataFrame(
                columns=['company_seller_used_id', 'day']),
            df_sales_sku[['company_seller_used_id', 'day']] if not df_sales_sku.empty else pd.DataFrame(
                columns=['company_seller_used_id', 'day']),
            df_traffic_sku[['company_seller_used_id', 'day']] if not df_traffic_sku.empty else pd.DataFrame(
                columns=['company_seller_used_id', 'day']),
            df_visitor_sku[['company_seller_used_id', 'day']] if not df_visitor_sku.empty else pd.DataFrame(
                columns=['company_seller_used_id', 'day']),
            df_sales_seller[['company_seller_used_id', 'day']] if not df_sales_seller.empty else pd.DataFrame(
                columns=['company_seller_used_id', 'day']),
            df_traffic_seller[['company_seller_used_id', 'day']] if not df_traffic_seller.empty else pd.DataFrame(
                columns=['company_seller_used_id', 'day']),
            df_visitor_seller[['company_seller_used_id', 'day']] if not df_visitor_seller.empty else pd.DataFrame(
                columns=['company_seller_used_id', 'day'])
        ]

        all_keys = pd.concat(key_frames, ignore_index=True).drop_duplicates() if any(
            not f.empty for f in key_frames) else pd.DataFrame(columns=['company_seller_used_id', 'day'])

        if active_sellers and not all_keys.empty:
            all_keys = all_keys[all_keys['company_seller_used_id'].isin(active_sellers)]

        if all_keys.empty:
            print(f"  ⚠️ No data returned for Client [{company_name}].", flush=True)
            return pd.DataFrame()

        merged = all_keys.copy()
        for df_part in [df_raw, df_api, df_sales_sku, df_traffic_sku, df_visitor_sku, df_sales_seller,
                        df_traffic_seller, df_visitor_seller]:
            if not df_part.empty:
                merged = merged.merge(df_part, on=['company_seller_used_id', 'day'], how='left')

        unpivoted_list = [
            merged[['company_seller_used_id', 'day']].assign(source='item', metric_name='Sales API V4 - Quantity',
                                                             collected_val=merged.get('api_v4_quantity'),
                                                             raw_val=merged.get('raw_quantity')),
            merged[['company_seller_used_id', 'day']].assign(source='item', metric_name='Sales API V4 - Revenue',
                                                             collected_val=merged.get('api_v4_revenue'),
                                                             raw_val=merged.get('raw_revenue')),
            merged[['company_seller_used_id', 'day']].assign(source='export_sku_sales',
                                                             metric_name='Sales SKU - Quantity',
                                                             collected_val=merged.get('sku_quantity'),
                                                             raw_val=merged.get('raw_quantity')),
            merged[['company_seller_used_id', 'day']].assign(source='export_sku_sales',
                                                             metric_name='Sales SKU - Revenue',
                                                             collected_val=merged.get('sku_revenue'),
                                                             raw_val=merged.get('raw_revenue')),
            merged[['company_seller_used_id', 'day']].assign(source='export_seller_sales',
                                                             metric_name='Sales Seller - Quantity',
                                                             collected_val=merged.get('seller_quantity'),
                                                             raw_val=merged.get('raw_quantity')),
            merged[['company_seller_used_id', 'day']].assign(source='export_seller_sales',
                                                             metric_name='Sales Seller - Revenue',
                                                             collected_val=merged.get('seller_revenue'),
                                                             raw_val=merged.get('raw_revenue')),
            merged[['company_seller_used_id', 'day']].assign(source='export_sku_traffic',
                                                             metric_name='Traffic SKU - Page View',
                                                             collected_val=merged.get('pageview__sku'),
                                                             raw_val=merged.get('raw_pageview__sku')),
            merged[['company_seller_used_id', 'day']].assign(source='export_sku_traffic',
                                                             metric_name='Traffic SKU - Unique Visitor',
                                                             collected_val=merged.get('visitor_sku'), raw_val=None),
            merged[['company_seller_used_id', 'day']].assign(source='export_seller_traffic',
                                                             metric_name='Traffic Seller - Page View',
                                                             collected_val=merged.get('pageview__seller'),
                                                             raw_val=merged.get('raw_pageview__seller')),
            merged[['company_seller_used_id', 'day']].assign(source='export_seller_traffic',
                                                             metric_name='Traffic Seller - Unique Visitor',
                                                             collected_val=merged.get('visitor_seller'),
                                                             raw_val=merged.get('raw_visitor_seller')),
        ]
        df_unpivoted = pd.concat(unpivoted_list, ignore_index=True)

        df_unpivoted['company_name'] = company_name
        df_unpivoted['accuracy_pct'] = df_unpivoted.apply(
            lambda r: (r['collected_val'] / r['raw_val']) * 100 if pd.notna(r['raw_val']) and r[
                'raw_val'] > 0 and pd.notna(r['collected_val']) else None,
            axis=1
        )

        df_unpivoted['qc_status'] = df_unpivoted.apply(calculate_qc_status, axis=1)

        final_client_df = df_unpivoted[[
            'company_name', 'company_seller_used_id', 'day', 'source',
            'metric_name', 'collected_val', 'raw_val', 'accuracy_pct', 'qc_status'
        ]].copy()

        final_client_df['seller_name'] = final_client_df['company_seller_used_id'].map(seller_mapping).fillna("")
        final_client_df['extracted_at'] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        # Save to staging Parquet by client and timestamp (DO NOT overwrite, preserve history)
        safe_company_filename = "".join(c for c in company_name if c.isalnum() or c in ("-", "_")).rstrip()
        client_dir = os.path.join(STAGING_DIR, safe_company_filename)
        os.makedirs(client_dir, exist_ok=True)

        timestamp_str = datetime.now().strftime("%Y%m%d_%H%M%S")
        staging_file = os.path.join(client_dir, f"{safe_company_filename}_{timestamp_str}.parquet")
        temp_staging_file = f"{staging_file}.tmp"

        final_client_df.to_parquet(temp_staging_file, index=False, engine="pyarrow")
        os.replace(temp_staging_file, staging_file)
        print(f"  💾 Saved new staging parquet (historical snapshot): {staging_file} ({len(final_client_df)} rows)", flush=True)

        snapshot_path = save_client_snapshot(company_name, final_client_df, timestamp_str=timestamp_str)
        print(f"  💾 Saved per-client DuckDB snapshot: {snapshot_path}", flush=True)

        return final_client_df

    except Exception as e:
        print(f"❌ Error processing Client [{company_name}]: {e}", flush=True)
        raise e
    finally:
        # Dispose connection pools of all engines to avoid lingering sessions on RDS database
        for eng_info in engines_info:
            try:
                eng_info["engine"].dispose()
            except Exception:
                pass


def consolidate_staging_to_snapshot():
    """
    Consolidate the latest staging Parquet file for each client in snapshots/staging/ into a DuckDB snapshot
    and safely update the primary qc_local_cache.duckdb file.
    Does not overwrite older parquet files, preserving complete history.
    """
    start_time = time.time()
    if not os.path.exists(STAGING_DIR):
        print(f"⚠️ Staging directory does not exist: {STAGING_DIR}", flush=True)
        return False

    latest_files = []

    # 1. Scan individual client subfolders: snapshots/staging/{company}/*.parquet
    for client_folder in os.listdir(STAGING_DIR):
        folder_path = os.path.join(STAGING_DIR, client_folder)
        if os.path.isdir(folder_path):
            files = glob.glob(os.path.join(folder_path, "*.parquet"))
            if files:
                # Select the parquet file with the latest modification time
                latest_f = max(files, key=os.path.getmtime)
                latest_files.append(latest_f)

    # 2. Fallback scan for files in root snapshots/staging/*.parquet (if any)
    root_files = glob.glob(os.path.join(STAGING_DIR, "*.parquet"))
    for rf in root_files:
        latest_files.append(rf)

    if not latest_files:
        print(f"⚠️ No staging parquet files found in {STAGING_DIR}!", flush=True)
        return False

    print(
        f"\n📦 Consolidating {len(latest_files)} latest client staging files into DuckDB...",
        flush=True
    )
    os.makedirs(SNAPSHOT_DIR, exist_ok=True)
    timestamp_str = datetime.now().strftime("%Y%m%d_%H%M%S")
    snapshot_path = os.path.join(SNAPSHOT_DIR, f"qc_cache_{timestamp_str}.duckdb")

    formatted_paths = [p.replace("\\", "/") for p in latest_files]
    file_list_sql = ", ".join(f"'{p}'" for p in formatted_paths)

    con = duckdb.connect(snapshot_path)
    con.execute(f"""
        CREATE OR REPLACE TABLE qc_accuracy_daily AS 
        SELECT 
            company_name, 
            company_seller_used_id, 
            day, 
            source, 
            metric_name, 
            collected_val, 
            raw_val, 
            accuracy_pct, 
            qc_status, 
            seller_name
        FROM read_parquet([{file_list_sql}])
    """)
    row_count = con.execute("SELECT count(*) FROM qc_accuracy_daily").fetchone()[0]
    con.close()

    # Safely copy to primary cache LATEST_CACHE_FILE
    # Note: In Docker bind mounts, mounting a single file directly causes os.replace() to fail with Errno 16 (Device or resource busy).
    # shutil.copyfile() opens and writes directly to the mounted file descriptor safely.
    try:
        shutil.copyfile(snapshot_path, LATEST_CACHE_FILE)
    except Exception as e:
        print(f"⚠️ Unable to update {LATEST_CACHE_FILE}: {e}", flush=True)

    apply_retention_policy()
    apply_staging_parquet_retention()

    print(
        f"🎉 Successfully consolidated {row_count} rows into {snapshot_path} and {LATEST_CACHE_FILE} in {time.time() - start_time:.2f}s!",
        flush=True
    )
    return True


def fetch_all_clients_data(max_client_workers=None, max_query_workers=None):
    """
    Fetch all clients and consolidate (100% compatible with Streamlit and Airflow).
    Supports round-robin database credential sessions and parallel execution.
    """
    credentials = DB_CREDENTIALS
    if not credentials and (not DEFAULT_DB_USER or not DEFAULT_DB_PASS):
        raise ValueError(
            "❌ No database credentials found in .env file!\n"
            "   Please check .env for variables: DB_USER_1/DB_PASS_1, DB_USER_2/DB_PASS_2... or DB_USER/DB_PASS."
        )

    start_all = time.time()
    clients = load_clients()

    if max_client_workers is None:
        # If 2 or more credentials, allow concurrent clients matching credential count
        # If 1 credential, run 1 client at a time to prevent exceeding connection quotas
        max_client_workers = min(len(clients), len(credentials)) if len(credentials) > 1 else 1

    print(
        f"\n🚀 Starting fetch cycle for {len(clients)} clients with {len(credentials)} database credentials "
        f"(Client Concurrency: {max_client_workers})...",
        flush=True
    )

    if max_client_workers > 1:
        with concurrent.futures.ThreadPoolExecutor(max_workers=max_client_workers) as executor:
            future_to_client = {
                executor.submit(
                    fetch_single_client,
                    c["company_name"],
                    c,
                    credentials,
                    idx,
                    max_query_workers
                ): c["company_name"]
                for idx, c in enumerate(clients)
            }
            for future in concurrent.futures.as_completed(future_to_client):
                c_name = future_to_client[future]
                try:
                    future.result()
                except Exception as e:
                    print(f"⚠️ Skipping client [{c_name}] due to error: {e}", flush=True)
    else:
        for idx, client in enumerate(clients):
            company_name = client["company_name"]
            try:
                fetch_single_client(company_name, client, credentials, idx, max_query_workers)
            except Exception as e:
                print(f"⚠️ Skipping client [{company_name}] due to error: {e}", flush=True)

    consolidate_staging_to_snapshot()
    print(f"\n🎉 Completed full sync cycle in {time.time() - start_all:.2f}s!", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="QC Data Ingestion & Ingestion Automation")
    parser.add_argument(
        "-c", "--client",
        nargs="+",
        help="Specify one or more company_name values to fetch and save (preserves history)"
    )
    parser.add_argument(
        "--consolidate",
        action="store_true",
        help="Consolidate the latest staging parquet files into DuckDB snapshot and update cache"
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=None,
        help="Number of client worker threads for full sync (default: auto-calculated from credential count)"
    )
    parser.add_argument(
        "--query-workers",
        type=int,
        default=None,
        help="Number of concurrent SQL query threads per client (default: auto-calculated from credential count)"
    )

    args = parser.parse_args()

    if args.client:
        for target_client in args.client:
            fetch_single_client(target_client, max_query_workers=args.query_workers)
    elif args.consolidate:
        consolidate_staging_to_snapshot()
    else:
        fetch_all_clients_data(max_client_workers=args.workers, max_query_workers=args.query_workers)
