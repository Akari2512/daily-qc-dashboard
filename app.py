from datetime import datetime, timezone
import json
import requests
import glob
import io
import os
import subprocess
import sys
import zipfile
import duckdb
import pandas as pd
import plotly.express as px
import streamlit as st

from export_excel import generate_excel_bytes_for_client

st.set_page_config(
    page_title="QC Accuracy Dashboard",
    page_icon="🔥",
    layout="wide",
)

st.markdown(
    """
    <style>
    .main .block-container {
        padding-top: 0.5rem !important;
        padding-bottom: 0.5rem !important;
    }

    div[data-testid="stVerticalBlock"] > div:has(div.sticky-header-anchor) {
        position: sticky;
        top: 2.875rem;
        background-color: #0d1117;
        z-index: 999;
        padding-top: 0.25rem;
        padding-bottom: 0.25rem;
        border-bottom: 1px solid #21262d;
        margin-bottom: 0.25rem;
    }

    div[data-testid="stMetric"] {
        background-color: #161b22;
        border: 1px solid #30363d;
        border-radius: 6px;
        padding: 4px 10px !important;
    }

    [data-testid="stMetricLabel"] {
        font-size: 0.75rem !important;
        color: #8b949e !important;
        margin-bottom: -2px !important;
    }

    [data-testid="stMetricValue"] {
        font-size: 1.1rem !important;
        line-height: 1.2 !important;
    }

    [data-testid="stMetricDelta"] {
        font-size: 0.75rem !important;
        color: #8b949e !important;
    }

    [data-testid="stMetricDelta"] svg {
        display: none !important;
    }

    .js-plotly-plot .plotly .draglayer,
    .js-plotly-plot .plotly .nsewdrag,
    div[data-testid="stPlotlyChart"] .main-svg {
        cursor: pointer !important;
    }
    </style>
    """,
    unsafe_allow_html=True,
)

SNAPSHOT_DIR = "snapshots"
STAGING_DIR = os.path.join(SNAPSHOT_DIR, "staging")
LATEST_CACHE_FILE = "qc_local_cache.duckdb"


def get_latest_staging_parquet_files():
    """Retrieve the latest Parquet file for each client from snapshots/staging/"""
    if not os.path.exists(STAGING_DIR):
        return []

    latest_files = []
    # 1. Scan client subfolders snapshots/staging/{company}/*.parquet
    for client_folder in os.listdir(STAGING_DIR):
        folder_path = os.path.join(STAGING_DIR, client_folder)
        if os.path.isdir(folder_path):
            files = glob.glob(os.path.join(folder_path, "*.parquet"))
            if files:
                latest_files.append(max(files, key=os.path.getmtime))

    # 2. Fallback scan for files in root snapshots/staging/*.parquet (if any)
    for f in glob.glob(os.path.join(STAGING_DIR, "*.parquet")):
        latest_files.append(f)

    return latest_files


def get_legacy_snapshot_files():
    """Return legacy global snapshots (if any) as fallback when a client has no dedicated snapshot."""
    file_list = []
    if os.path.exists(LATEST_CACHE_FILE):
        file_list.append((os.path.getmtime(LATEST_CACHE_FILE), LATEST_CACHE_FILE))
    if os.path.exists(SNAPSHOT_DIR):
        for fpath in glob.glob(os.path.join(SNAPSHOT_DIR, "qc_cache_*.duckdb")):
            file_list.append((os.path.getmtime(fpath), fpath))
    file_list.sort(key=lambda x: x[0], reverse=True)
    return file_list


@st.cache_data(ttl=60)
def get_available_clients():
    """List clients that have per-client DuckDB/Parquet snapshots or appear in legacy snapshots."""
    clients_set = set()
    if os.path.exists(SNAPSHOT_DIR):
        for entry in os.scandir(SNAPSHOT_DIR):
            if entry.is_dir() and entry.name != "staging" and glob.glob(os.path.join(entry.path, "qc_cache_*.duckdb")):
                clients_set.add(entry.name)

    if os.path.exists(STAGING_DIR):
        for entry in os.scandir(STAGING_DIR):
            if entry.is_dir() and glob.glob(os.path.join(entry.path, "*.parquet")):
                clients_set.add(entry.name)

    legacy_files = get_legacy_snapshot_files()
    if legacy_files:
        try:
            con = duckdb.connect(legacy_files[0][1], read_only=True)
            rows = con.execute("SELECT DISTINCT company_name FROM qc_accuracy_daily WHERE company_name IS NOT NULL").fetchall()
            con.close()
            for (cname,) in rows:
                clients_set.add(str(cname))
        except Exception:
            pass

    return sorted(clients_set)


def get_available_snapshots_for_client(company_name):
    """Get snapshots for a specific client (staging Parquet & per-client DuckDB, fallback to legacy global)."""
    file_list = []
    safe_company = "".join(c for c in company_name if c.isalnum() or c in ("-", "_")).rstrip()

    staging_client_dir = os.path.join(STAGING_DIR, safe_company)
    if os.path.exists(staging_client_dir):
        for fpath in glob.glob(os.path.join(staging_client_dir, "*.parquet")):
            file_list.append((os.path.getmtime(fpath), fpath, "Parquet"))

    client_dir = os.path.join(SNAPSHOT_DIR, company_name)
    if os.path.exists(client_dir):
        for fpath in glob.glob(os.path.join(client_dir, "qc_cache_*.duckdb")):
            file_list.append((os.path.getmtime(fpath), fpath, "DuckDB"))

    file_list.sort(key=lambda x: x[0], reverse=True)

    if not file_list:
        file_list = [(mtime, fpath, "DuckDB") for mtime, fpath in get_legacy_snapshot_files()]

    snapshots = {}
    for idx, (mtime, fpath, kind) in enumerate(file_list):
        dt_str = datetime.fromtimestamp(mtime).strftime("%Y-%m-%d %H:%M:%S")
        icon = "⚡" if idx == 0 else "📁"
        label = f"{icon} {kind} ({dt_str})"

        while label in snapshots:
            label += " "

        snapshots[label] = fpath

    return snapshots


@st.cache_data(ttl=5)
def load_data_from_snapshot(file_path, file_mtime, company_name=None):
    if not file_path or not os.path.exists(file_path):
        return pd.DataFrame(), None, 0

    snapshot_time = datetime.fromtimestamp(file_mtime).strftime("%Y-%m-%d %H:%M:%S")
    file_size_mb = os.path.getsize(file_path) / (1024 * 1024)

    if str(file_path).endswith(".parquet"):
        formatted_path = file_path.replace("\\", "/")
        con = duckdb.connect()
        if company_name:
            df = con.execute(
                f"SELECT * FROM read_parquet('{formatted_path}') WHERE company_name = ?",
                [company_name],
            ).df()
        else:
            df = con.execute(f"SELECT * FROM read_parquet('{formatted_path}')").df()
        con.close()
    else:
        con = duckdb.connect(file_path, read_only=True)
        if company_name:
            df = con.execute(
                "SELECT * FROM qc_accuracy_daily WHERE company_name = ?",
                [company_name],
            ).df()
        else:
            df = con.execute("SELECT * FROM qc_accuracy_daily").df()
        con.close()

    if not df.empty and "company_seller_used_id" in df.columns:
        df = df[
            df["company_seller_used_id"].notna()
            & (df["company_seller_used_id"].astype(str).str.strip() != "")
        ].copy()

    if "seller_name" not in df.columns:
        df["seller_name"] = ""
    df["seller_name"] = df["seller_name"].fillna("")

    return df, snapshot_time, file_size_mb


@st.cache_data(ttl=10)
def load_client_master_sellers(company_name):
    """Đọc toàn bộ master list seller từ file CSV của client (nếu có) để không bỏ sót seller nào."""
    possible_paths = [
        f"{company_name}.csv",
        os.path.join("data", f"{company_name}.csv"),
        os.path.join("clients", f"{company_name}.csv"),
        os.path.join("sellers", f"{company_name}.csv"),
    ]
    # Tìm đệ quy nếu nằm trong thư mục con bất kỳ
    if not any(os.path.exists(p) for p in possible_paths):
        matched = glob.glob(f"**/{company_name}.csv", recursive=True)
        if matched:
            possible_paths.insert(0, matched[0])

    for csv_path in possible_paths:
        if os.path.exists(csv_path):
            try:
                df_csv = pd.read_csv(csv_path)
                if "seller_id" in df_csv.columns:
                    df_csv = df_csv[df_csv["seller_id"].notna()].copy()
                    df_csv["seller_id"] = df_csv["seller_id"].astype(str).str.strip()
                    df_csv["company_seller_used_id"] = f"{company_name} - " + df_csv["seller_id"]
                    name_map = {}
                    if "seller_name" in df_csv.columns:
                        name_map = dict(
                            zip(
                                df_csv["company_seller_used_id"],
                                df_csv["seller_name"].fillna("").astype(str).str.strip(),
                            )
                        )
                    master_ids = sorted(df_csv["company_seller_used_id"].unique())
                    return master_ids, name_map
            except Exception as e:
                print(f"⚠️ Không thể đọc master CSV {csv_path}: {e}")
    return [], {}


filter_container = st.sidebar.container()
st.sidebar.markdown("---")
snapshot_container = st.sidebar.container()

companies = get_available_clients()

if not companies:
    st.error("⚠️ No snapshot files found! Please run the ETL pipeline first.")
    st.stop()

with filter_container:
    st.header("🔍 Data Filters")
    selected_company = st.selectbox("Select Company", companies)

available_snapshots = get_available_snapshots_for_client(selected_company)

if not available_snapshots:
    st.error(f"⚠️ No snapshot files found for {selected_company}!")
    st.stop()

with snapshot_container.expander("📷 Audit Sync Snapshot", expanded=False):
    selected_snapshot_label = st.selectbox(
        "Select Snapshot to Audit",
        options=list(available_snapshots.keys()),
        key=f"snapshot_select_{selected_company}",
        help="Select a historical snapshot record for this client to audit past data.",
    )

    selected_snapshot_path = available_snapshots[selected_snapshot_label]
    df, snapshot_time, file_size_mb = load_data_from_snapshot(
        selected_snapshot_path,
        os.path.getmtime(selected_snapshot_path),
        selected_company,
    )

    col_sync_1, col_sync_2 = st.columns(2)
    with col_sync_1:
        if st.button(f"🔄 Sync {selected_company}", width="stretch"):
            with st.spinner(f"Fetching data for {selected_company}..."):
                try:
                    sub_env = {**os.environ, "PYTHONIOENCODING": "utf-8"}
                    result = subprocess.run(
                        [sys.executable, "fetch_data.py", "--client", selected_company],
                        capture_output=True,
                        text=True,
                        encoding="utf-8",
                        errors="replace",
                        env=sub_env,
                    )
                    if result.returncode == 0:
                        st.success(f"✅ Synced {selected_company}!")
                        st.cache_data.clear()
                        st.rerun()
                    else:
                        st.error(f"❌ ETL Error: {result.stderr or result.stdout}")
                except Exception as e:
                    st.error(f"❌ Execution Error: {e}")
    with col_sync_2:
        if st.button("🔄 Sync All", width="stretch"):
            with st.spinner("Executing fetch_data.py for all clients..."):
                try:
                    sub_env = {**os.environ, "PYTHONIOENCODING": "utf-8"}
                    result = subprocess.run(
                        [sys.executable, "fetch_data.py"],
                        capture_output=True,
                        text=True,
                        encoding="utf-8",
                        errors="replace",
                        env=sub_env,
                    )
                    if result.returncode == 0:
                        st.success("✅ All clients synced!")
                        st.cache_data.clear()
                        st.rerun()
                    else:
                        st.error(f"❌ ETL Error: {result.stderr or result.stdout}")
                except Exception as e:
                    st.error(f"❌ Execution Error: {e}")

    if selected_snapshot_path == "__LATEST_PARQUET__":
        latest_count = len(get_latest_staging_parquet_files())
        st.caption(f"⚡ Source: **Latest Parquet Staging** ({latest_count} clients, {file_size_mb:.2f} MB)")
    else:
        st.caption(f"📦 File: `{os.path.basename(selected_snapshot_path)}` ({file_size_mb:.2f} MB)")

def get_all_client_names():
    if os.path.exists("clients.json"):
        try:
            with open("clients.json", "r", encoding="utf-8") as f:
                data = json.load(f)
                return [c["company_name"] for c in data if "company_name" in c]
        except Exception:
            return []
    return []


def trigger_airflow_custom_dag(selected_clients):
    """
    Trigger dag_qc_data_fetch_custom on Airflow 3 via REST API (JWT Auth + /api/v2).
    If Airflow is offline, fallback to running fetch_data.py locally.
    """
    api_url = os.getenv("AIRFLOW_API_URL", "http://localhost:8080")
    user = os.getenv("AIRFLOW_USER", "admin")
    password = os.getenv("AIRFLOW_PASS", "admin")

    try:
        # Step 1: Obtain JWT access_token from Airflow 3
        token_resp = requests.post(
            f"{api_url}/auth/token",
            data={"username": user, "password": password},
            timeout=5,
        )
        if token_resp.status_code not in (200, 201):
            return False, f"Airflow authentication failed ({token_resp.status_code}): {token_resp.text}"

        token_data = token_resp.json()
        access_token = token_data.get("access_token")
        if not access_token:
            return False, "Failed to retrieve access_token from Airflow API."

        # Step 2: Call POST /api/v2/dags/{dag_id}/dagRuns
        endpoint = f"{api_url}/api/v2/dags/dag_qc_data_fetch_custom/dagRuns"
        headers = {
            "Authorization": f"Bearer {access_token}",
            "Content-Type": "application/json",
        }
        now_iso = datetime.now(timezone.utc).isoformat()
        payload = {
            "logical_date": now_iso,
            "conf": {
                "selected_clients": selected_clients
            }
        }

        resp = requests.post(
            endpoint,
            json=payload,
            headers=headers,
            timeout=10,
        )
        if resp.status_code in (200, 201):
            run_data = resp.json()
            dag_run_id = run_data.get("dag_run_id", "N/A")
            return True, f"Triggered Airflow DAG successfully! (Run ID: `{dag_run_id}`)"
        else:
            return False, f"Airflow API Error ({resp.status_code}): {resp.text}"
    except requests.exceptions.RequestException as e:
        return None, str(e)


with snapshot_container.expander("🎯 Custom Client Sync (Airflow)", expanded=False):
    st.write("Select one or more clients to trigger on-demand pipeline:")
    all_clients = get_all_client_names()

    col_btn1, col_btn2 = st.columns(2)
    if col_btn1.button("Select All", use_container_width=True):
        st.session_state["selected_sync_clients"] = all_clients
    if col_btn2.button("Clear All", use_container_width=True):
        st.session_state["selected_sync_clients"] = []

    current_selection = st.session_state.get("selected_sync_clients", [])

    selected_clients_to_run = st.multiselect(
        "Clients to sync:",
        options=all_clients,
        default=current_selection,
        help="Only selected clients will run; others will be skipped.",
        key="custom_clients_multiselect",
    )

    if st.button("🚀 Trigger Sync for Selected Clients", use_container_width=True):
        if not selected_clients_to_run:
            st.warning("⚠️ Please select at least 1 client to proceed!")
        else:
            with st.spinner(f"Sending trigger request for {len(selected_clients_to_run)} client(s)..."):
                ok, msg = trigger_airflow_custom_dag(selected_clients_to_run)
                if ok is True:
                    st.success(f"✅ {msg}")
                    st.markdown("[🔗 Open Airflow Web UI to monitor progress](http://localhost:8080/dags/dag_qc_data_fetch_custom/grid)")
                elif ok is False:
                    st.error(f"❌ {msg}")
                else:
                    st.info(f"ℹ️ Airflow offline ({msg}). Automatically switching to local execution...")
                    all_success = True
                    for c in selected_clients_to_run:
                        sub_res = subprocess.run(["python", "fetch_data.py", "--client", c], capture_output=True, text=True)
                        if sub_res.returncode != 0:
                            st.error(f"❌ Error fetching client [{c}]: {sub_res.stderr}")
                            all_success = False
                            break
                    if all_success:
                        sub_res = subprocess.run(["python", "fetch_data.py", "--consolidate"], capture_output=True, text=True)
                        if sub_res.returncode == 0:
                            st.success(f"✅ Successfully synced and consolidated {len(selected_clients_to_run)} client(s)!")
                            st.cache_data.clear()
                            st.rerun()
                        else:
                            st.error(f"❌ Error consolidating: {sub_res.stderr}")


with filter_container:
    if df.empty:
        st.warning(f"⚠️ Selected snapshot contains no valid data for {selected_company}.")
        st.stop()

    df_company_ui = df
    metrics = sorted(df_company_ui["metric_name"].dropna().unique())
    selected_metric = st.selectbox("Select Metric", metrics)

    # Lấy toàn bộ seller từ file CSV master list của client (kết hợp với DB để không thiếu seller nào)
    master_sellers_csv, csv_name_map = load_client_master_sellers(selected_company)
    db_sellers_company = sorted(df_company_ui["company_seller_used_id"].dropna().unique())
    all_sellers_ui = sorted(set(master_sellers_csv).union(set(db_sellers_company)))

    db_name_map = (
        dict(zip(df_company_ui["company_seller_used_id"], df_company_ui["seller_name"]))
        if "seller_name" in df_company_ui.columns
        else {}
    )
    # Ưu tiên lấy tên từ CSV master list nếu DB trống
    seller_name_dict = {**db_name_map, **{k: v for k, v in csv_name_map.items() if v}}

    def format_seller_display(seller_id_str):
        name = seller_name_dict.get(seller_id_str, "")
        last_4 = seller_id_str[-4:] if len(seller_id_str) >= 4 else seller_id_str
        if name and pd.notna(name) and str(name).strip() != "":
            return f"{name} | {seller_id_str} | ...{last_4}"
        return f"{seller_id_str} | ...{last_4}"

    # Key động theo Company & Metric để tự động reset về Select All khi đổi Company/Metric
    cb_key = f"select_all_cb_{selected_company}_{selected_metric}"
    ms_key = f"seller_ms_{selected_company}_{selected_metric}"

    if cb_key not in st.session_state:
        st.session_state[cb_key] = True
    if ms_key not in st.session_state:
        st.session_state[ms_key] = list(all_sellers_ui)

    def handle_select_all_change():
        if st.session_state[cb_key]:
            st.session_state[ms_key] = list(all_sellers_ui)
        else:
            st.session_state[ms_key] = []

    def handle_multiselect_change():
        current_selected = st.session_state[ms_key]
        st.session_state[cb_key] = set(current_selected) == set(all_sellers_ui)

    st.checkbox(
        "Select All Sellers",
        key=cb_key,
        on_change=handle_select_all_change,
    )

    st.multiselect(
        "Select Seller ID",
        options=all_sellers_ui,
        format_func=format_seller_display,
        key=ms_key,
        on_change=handle_multiselect_change,
        help="Type to search by seller name, seller id, or company_seller_id",
    )

    apply_filters = st.button("🚀 Apply Filters", width="stretch", type="primary")

    if "applied_filters" not in st.session_state:
        st.session_state["applied_filters"] = {
            "company": selected_company,
            "metric": selected_metric,
            "sellers": list(all_sellers_ui),
        }

    if apply_filters:
        st.session_state["applied_filters"] = {
            "company": selected_company,
            "metric": selected_metric,
            "sellers": list(st.session_state[ms_key]),
        }

    applied_company = st.session_state["applied_filters"]["company"]
    applied_metric = st.session_state["applied_filters"]["metric"]
    applied_sellers = st.session_state["applied_filters"]["sellers"]

    # Lấy master list cho applied_company
    applied_master_csv, applied_csv_name_map = load_client_master_sellers(applied_company)

    def get_company_df(cname):
        if cname == selected_company:
            return df
        snaps = get_available_snapshots_for_client(cname)
        if not snaps:
            return pd.DataFrame()
        latest_path = next(iter(snaps.values()))
        df_c, _, _ = load_data_from_snapshot(latest_path, os.path.getmtime(latest_path), cname)
        return df_c

    if applied_company not in companies:
        applied_company = selected_company
        df_comp_fallback = get_company_df(applied_company)
        applied_metric = sorted(df_comp_fallback["metric_name"].dropna().unique())[0]
        applied_master_csv, applied_csv_name_map = load_client_master_sellers(applied_company)
        db_fallback_sellers = sorted(df_comp_fallback["company_seller_used_id"].dropna().unique())
        applied_sellers = sorted(set(applied_master_csv).union(set(db_fallback_sellers)))
    else:
        df_comp_check = get_company_df(applied_company)
        valid_metrics = sorted(df_comp_check["metric_name"].dropna().unique())
        if not valid_metrics or applied_metric not in valid_metrics:
            applied_metric = valid_metrics[0] if valid_metrics else selected_metric
            db_check_sellers = sorted(df_comp_check["company_seller_used_id"].dropna().unique()) if not df_comp_check.empty else []
            applied_sellers = sorted(set(applied_master_csv).union(set(db_check_sellers)))

    df_company = get_company_df(applied_company)
    df_metric = df_company[df_company["metric_name"] == applied_metric].copy()
    df_display = df_metric[df_metric["company_seller_used_id"].isin(applied_sellers)].copy()

    st.markdown("---")
    st.subheader("📥 Export Excel")

    export_scope = st.radio(
        "Export Scope:",
        options=["Selected Client", "All Clients"],
        index=0,
        help="Choose whether to export 5-tab Excel for the selected client or all clients.",
    )

    if not df.empty:
        time_str = datetime.now().strftime("%Y%m%d_%H%M%S")
        if export_scope == "Selected Client":
            df_selected_client = df
            if not df_selected_client.empty:
                excel_bytes = generate_excel_bytes_for_client(df_selected_client, selected_company)
                clean_company = selected_company.replace(" ", "_").lower()
                export_filename = f"{clean_company}_qc_export_{time_str}.xlsx"

                st.download_button(
                    label=f"📊 Download Excel ({selected_company})",
                    data=excel_bytes,
                    file_name=export_filename,
                    mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                    width="stretch",
                )
            else:
                st.warning("⚠️ No data available for this client.")
        else:
            zip_buffer = io.BytesIO()
            with zipfile.ZipFile(zip_buffer, "w", zipfile.ZIP_DEFLATED) as zip_file:
                for company_name_item in companies:
                    df_client_item = get_company_df(company_name_item)
                    if df_client_item.empty:
                        continue
                    client_excel_bytes = generate_excel_bytes_for_client(df_client_item, company_name_item)
                    clean_c_name = str(company_name_item).replace(" ", "_").lower()
                    zip_file.writestr(f"{clean_c_name}_qc_export.xlsx", client_excel_bytes)

            zip_buffer.seek(0)
            st.download_button(
                label="📦 Download All Clients",
                data=zip_buffer,
                file_name=f"all_clients_qc_exports_{time_str}.zip",
                mime="application/zip",
                width="stretch",
            )

# --- REINDEX LATERAL MATRIX (FULL DATES X SELECTED SELLERS) ---
if not df_display.empty or applied_sellers:
    if not df_display.empty:
        df_display["day"] = pd.to_datetime(df_display["day"]).dt.strftime("%Y-%m-%d")

    all_days = sorted(pd.to_datetime(df_metric["day"]).dt.strftime("%Y-%m-%d").unique())

    if all_days and applied_sellers:
        full_grid = pd.MultiIndex.from_product(
            [applied_sellers, all_days],
            names=["company_seller_used_id", "day"]
        ).to_frame().reset_index(drop=True)

        df_display = pd.merge(
            full_grid,
            df_display,
            on=["company_seller_used_id", "day"],
            how="left"
        )

        df_display["qc_status"] = df_display["qc_status"].fillna("NO_DATA")
        df_display["collected_val"] = df_display["collected_val"].fillna(0)
        df_display["raw_val"] = df_display["raw_val"].fillna(0)
        df_display["accuracy_pct"] = df_display["accuracy_pct"].fillna(0)
        df_display["company_name"] = df_display["company_name"].fillna(applied_company)
        df_display["metric_name"] = df_display["metric_name"].fillna(applied_metric)

        db_id_to_name = (
            dict(zip(df_company["company_seller_used_id"], df_company["seller_name"]))
            if "seller_name" in df_company.columns
            else {}
        )
        merged_name_map = {**db_id_to_name, **{k: v for k, v in applied_csv_name_map.items() if v}}
        df_display["seller_name"] = df_display["company_seller_used_id"].map(merged_name_map).fillna("")

with st.container():
    st.markdown('<div class="sticky-header-anchor"></div>', unsafe_allow_html=True)

    # Tính tổng số lượng seller đầy đủ từ cả CSV master list và DB
    all_company_sellers_total = set(applied_master_csv).union(set(df_company["company_seller_used_id"].dropna().unique()))
    total_sellers_count = len(all_company_sellers_total)

    st.markdown(
        f"""
        <div style="margin-bottom: 6px;">
            <div style="display: flex; justify-content: space-between; align-items: center;">
                <h3 style="margin: 0; font-size: 1.4rem; font-weight: 700; color: #f0f6fc;">🔥 QC Accuracy Dashboard</h3>
                <span style="font-size: 0.8rem; color: #8b949e;">
                    Snapshot: <code style="color: #3fb950; background: #161b22; padding: 2px 6px; border-radius: 4px;">{snapshot_time}</code>
                </span>
            </div>
            <div style="margin-top: 4px; font-size: 1.05rem; display: flex; gap: 12px; align-items: center;">
                <span style="color: #8b949e;">Company: 
                    <strong style="color: #58a6ff; background: #1f242c; padding: 3px 8px; border-radius: 6px; border: 1px solid #30363d;">
                        {applied_company}
                    </strong>
                </span>
                <span style="color: #8b949e;">Total Sellers: 
                    <strong style="color: #d2a8ff; background: #1f242c; padding: 3px 8px; border-radius: 6px; border: 1px solid #30363d;">
                        {total_sellers_count}
                    </strong>
                </span>
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )

    total_count = len(df_display)
    good_count = (df_display["qc_status"] == "GOOD").sum()
    critical_count = (df_display["qc_status"] == "CRITICAL").sum()
    has_data_count = (df_display["qc_status"] == "HAS_DATA").sum()
    no_data_count = (df_display["qc_status"] == "NO_DATA").sum()

    good_pct = (good_count / total_count * 100) if total_count else 0
    critical_pct = (critical_count / total_count * 100) if total_count else 0
    has_data_pct = (has_data_count / total_count * 100) if total_count else 0
    no_data_pct = (no_data_count / total_count * 100) if total_count else 0

    col1, col2, col3, col4 = st.columns(4)
    col1.metric("🟩 GOOD (95-105%)", f"{good_count:,}", f"{good_pct:.1f}%", delta_color="off")
    col2.metric("🟥 CRITICAL", f"{critical_count:,}", f"{critical_pct:.1f}%", delta_color="off")
    col3.metric("🟦 HAS DATA", f"{has_data_count:,}", f"{has_data_pct:.1f}%", delta_color="off")
    col4.metric("⬛ NO DATA", f"{no_data_count:,}", f"{no_data_pct:.1f}%", delta_color="off")

    st.markdown(
        f"<h4 style='margin: 6px 0 0 0; font-size: 1.05rem; color: #c9d1d9;'>🔥 Heatmap Matrix: {applied_metric}</h4>",
        unsafe_allow_html=True)

if df_display.empty:
    st.info("No data matches the selected Seller filter.")
else:
    color_map = {
        "GOOD": "#2ea043",
        "CRITICAL": "#da3633",
        "HAS_DATA": "#1f6beb",
        "NO_DATA": "#21262d",
    }

    # Clearly display seller_id with shop name on the Y-axis
    def make_chart_y_label(row):
        sid = row["company_seller_used_id"]
        sname = row.get("seller_name", "")
        if sname and pd.notna(sname) and str(sname).strip() != "":
            return f"{sid}   |   {sname}"
        return sid

    df_display["chart_y_label"] = df_display.apply(make_chart_y_label, axis=1)
    df_display = df_display.sort_values(by=["day", "company_seller_used_id"])

    fig = px.scatter(
        df_display,
        x="day",
        y="chart_y_label",
        color="qc_status",
        color_discrete_map=color_map,
        custom_data=[
            "company_seller_used_id",
            "seller_name",
            "collected_val",
            "raw_val",
            "accuracy_pct",
            "qc_status",
        ],
    )

    fig.update_traces(
        marker=dict(symbol="square", size=14),
        hovertemplate=(
            "<b>Seller ID</b>=%{customdata[0]}<br>"
            "<b>Seller Name</b>=%{customdata[1]}<br>"
            "<b>Date</b>=%{x}<br>"
            "<b>Database</b>=%{customdata[2]:,.0f}<br>"
            "<b>Raw Input</b>=%{customdata[3]:,.0f}<br>"
            "<b>Accuracy (%)</b>=%{customdata[4]:.2f}<br>"
            "<b>QC Status</b>=%{customdata[5]}"
            "<extra></extra>"
        ),
    )

    unique_sellers_raw = sorted(df_display["company_seller_used_id"].unique())
    id_to_chart_label = dict(zip(df_display["company_seller_used_id"], df_display["chart_y_label"]))
    unique_chart_labels = [id_to_chart_label[s] for s in unique_sellers_raw if s in id_to_chart_label]
    num_sellers = len(unique_sellers_raw)

    chart_height = max(350, num_sellers * 32)

    fig.update_layout(
        plot_bgcolor="#0d1117",
        paper_bgcolor="#0d1117",
        font=dict(color="#c9d1d9"),
        height=chart_height,
        showlegend=False,
        margin=dict(l=0, r=10, t=10, b=10),
        xaxis=dict(
            type="category",
            title="",
            tickangle=-45,
            gridcolor="#21262d",
            categoryorder="category descending",
        ),
        yaxis=dict(
            type="category",
            title="",
            gridcolor="#21262d",
            categoryorder="array",
            categoryarray=unique_chart_labels,
            autorange="reversed",
        ),
    )

    st.plotly_chart(fig, width="stretch", config={"displayModeBar": False})

with st.expander("📋 View Detailed Data Table (Critical Issues Only)"):
    df_critical = df_display[df_display["qc_status"] == "CRITICAL"].sort_values(
        by=["day", "company_seller_used_id"],
        ascending=[False, True]
    )

    if df_critical.empty:
        st.success("🎉 No CRITICAL issues found for the selected filter!")
    else:
        st.dataframe(
            df_critical[[
                "company_name", "company_seller_used_id", "seller_name", "day", "metric_name",
                "collected_val", "raw_val", "accuracy_pct", "qc_status"
            ]],
            width="stretch",
        )