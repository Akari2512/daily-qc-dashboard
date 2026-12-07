import duckdb
import pandas as pd

CSV_FILE_PATH = "sales_traffic_daily.csv"
DUCKDB_PATH = "snapshots/qc_cache_20261007_141731.duckdb"


def clean_num(v):
    """Convert numeric values from Sheet to float."""
    if pd.isna(v) or str(v).strip().lower() in ['-', 'no input', 'none', 'no data', '']:
        return None
    try:
        return float(str(v).replace(',', '').strip())
    except ValueError:
        return None


def clean_acc(v):
    """Convert accuracy percentage from Sheet to float (0.0 - 1.0)."""
    if pd.isna(v) or str(v).strip().lower() in ['-', 'no input', 'none', 'no data', '']:
        return None
    s = str(v).strip().replace(',', '')
    if s.endswith('%'):
        try:
            return float(s.rstrip('%')) / 100.0
        except ValueError:
            return None
    try:
        v_float = float(s)
        return v_float if v_float <= 1.0 else v_float / 100.0
    except ValueError:
        return None


def derive_flag(collected, raw, accuracy):
    """Determine QC flag status according to QC rules."""
    if raw is None:
        return 'NO_BENCHMARK'
    if collected is None:
        return 'NO_DATA'
    if accuracy is not None:
        return 'MATCH' if abs(accuracy - 1.0) < 0.0001 else 'MISMATCH'
    return 'MATCH' if abs(collected - raw) < 0.0001 else 'MISMATCH'


def check_num_mismatch(val1, val2, tol=0.001):
    """Check numerical discrepancy between 2 values (handles NaN / None safely)."""
    if pd.isna(val1) and pd.isna(val2):
        return False
    if pd.isna(val1) or pd.isna(val2):
        return True
    return abs(val1 - val2) > tol


def run_reconciliation():
    print("⏳ Reading and parsing data from Google Sheet...")
    df_raw = pd.read_csv(CSV_FILE_PATH, header=None, low_memory=False)

    # 1. Extract all 4 metrics from Google Sheet
    records = []
    for row_idx in range(5, len(df_raw)):
        seller_id = df_raw.iloc[row_idx, 0]
        if pd.isna(seller_id) or not str(seller_id).strip():
            continue
        seller_id = str(seller_id).strip()

        # Scan across 27 days (Accuracy: Cols 12..38 | Collected: Cols 40..66 | Raw BP: Cols 68..94)
        for col_idx in range(12, 39):
            day = df_raw.iloc[4, col_idx]
            if pd.isna(day) or not str(day).strip():
                continue

            val_acc = df_raw.iloc[row_idx, col_idx]
            val_collected = df_raw.iloc[row_idx, col_idx + 28]  # Offset +28 to Raw API block
            val_raw = df_raw.iloc[row_idx, col_idx + 56]  # Offset +56 to BP Benchmark block

            c_val = clean_num(val_collected)
            r_val = clean_num(val_raw)
            a_val = clean_acc(val_acc)
            flg = derive_flag(c_val, r_val, a_val)

            records.append({
                'company_seller_used_id': seller_id,
                'day': str(day).strip(),
                'sheet_collected_val': c_val,
                'sheet_raw_val': r_val,
                'sheet_accuracy': a_val,
                'sheet_flag': flg
            })

    df_sheet = pd.DataFrame(records)
    active_sellers = df_sheet['company_seller_used_id'].unique().tolist()
    print(f"📊 Found {len(active_sellers)} Active Sellers on Google Sheet with {len(df_sheet):,} daily records.")

    # 2. Query DuckDB dynamically (with auto column name inspection)
    print("⏳ Connecting to DuckDB and inspecting column schema...")
    con = duckdb.connect(DUCKDB_PATH, read_only=True)

    # Auto-detect actual column list from DuckDB table
    table_info = con.execute("DESCRIBE qc_accuracy_daily").fetchall()
    db_cols = [row[0] for row in table_info]

    # Safe column name mapping
    collected_col = "collected_val" if "collected_val" in db_cols else "NULL"
    raw_col = "raw_val" if "raw_val" in db_cols else "NULL"
    acc_col = "accuracy_pct" if "accuracy_pct" in db_cols else ("accuracy" if "accuracy" in db_cols else "NULL")
    flag_col = "flag" if "flag" in db_cols else (
        "qc_flag" if "qc_flag" in db_cols else ("status" if "status" in db_cols else "NULL"))

    placeholders = ', '.join(['?'] * len(active_sellers))
    query = f"""
        SELECT 
            company_seller_used_id,
            CAST(day AS VARCHAR) AS day,
            {collected_col} AS db_collected_val,
            {raw_col} AS db_raw_val,
            {acc_col} AS db_accuracy,
            {flag_col} AS db_flag
        FROM qc_accuracy_daily
        WHERE company_seller_used_id IN ({placeholders})
    """
    df_db = con.execute(query, active_sellers).df()
    con.close()

    # If DuckDB does not store a flag column, compute db_flag automatically in Python
    if df_db['db_flag'].isna().all():
        print("ℹ️ DuckDB does not contain `flag` column; calculating `db_flag` dynamically from DuckDB data...")
        df_db['db_flag'] = df_db.apply(
            lambda r: derive_flag(
                r['db_collected_val'] if pd.notna(r['db_collected_val']) else None,
                r['db_raw_val'] if pd.notna(r['db_raw_val']) else None,
                r['db_accuracy'] if pd.notna(r['db_accuracy']) else None
            ),
            axis=1
        )

    print(f"📦 Retrieved {len(df_db):,} records from DuckDB.")

    # 3. Perform LEFT JOIN reconciliation
    print("🔍 Reconciling 4 metrics (Collected, Raw, Accuracy, Flag)...")
    merged = pd.merge(
        df_sheet,
        df_db,
        on=['company_seller_used_id', 'day'],
        how='left',
        indicator=True
    )

    # Evaluate discrepancy for each metric
    merged['mismatch_collected'] = merged.apply(
        lambda r: check_num_mismatch(r['sheet_collected_val'], r['db_collected_val']), axis=1)
    merged['mismatch_raw'] = merged.apply(lambda r: check_num_mismatch(r['sheet_raw_val'], r['db_raw_val']), axis=1)
    merged['mismatch_acc'] = merged.apply(lambda r: check_num_mismatch(r['sheet_accuracy'], r['db_accuracy']), axis=1)
    merged['mismatch_flag'] = merged.apply(
        lambda r: (str(r['sheet_flag']).strip() != str(r['db_flag']).strip()) if (
                    pd.notna(r['sheet_flag']) or pd.notna(r['db_flag'])) else False,
        axis=1
    )

    # Categorize discrepancy records
    missing_in_db = merged[merged['_merge'] == 'left_only']
    value_mismatches = merged[
        (merged['_merge'] == 'both') & (
                merged['mismatch_collected'] |
                merged['mismatch_raw'] |
                merged['mismatch_acc'] |
                merged['mismatch_flag']
        )
        ]

    total_discrepancies = len(missing_in_db) + len(value_mismatches)

    # 4. Report reconciliation results
    print("\n" + "=" * 60)
    print("📌 COMPREHENSIVE RECONCILIATION RESULTS (ACTIVE SELLERS: GOOGLE SHEET VS DUCKDB)")
    print("=" * 60)
    print(f"Total records on Google Sheet: {len(df_sheet):,}")
    print(f"✅ Fully matched (all 4 metrics): {len(df_sheet) - total_discrepancies:,}")
    print(f"⚠️ Missing in DuckDB: {len(missing_in_db):,} records")
    print(f"❌ Metric mismatches (Collected / Raw / Accuracy / Flag): {len(value_mismatches):,} records")

    if len(value_mismatches) > 0:
        print("\n🔍 Discrepancy breakdown by metric:")
        print(f"  - Collected Val mismatch: {len(merged[(merged['_merge'] == 'both') & merged['mismatch_collected']]):,}")
        print(f"  - Raw Benchmark Val mismatch: {len(merged[(merged['_merge'] == 'both') & merged['mismatch_raw']]):,}")
        print(f"  - Accuracy mismatch: {len(merged[(merged['_merge'] == 'both') & merged['mismatch_acc']]):,}")
        print(f"  - Flag mismatch: {len(merged[(merged['_merge'] == 'both') & merged['mismatch_flag']]):,}")

    if total_discrepancies > 0:
        all_issues = pd.concat([missing_in_db, value_mismatches])

        # Add numerical delta columns for easy tracking
        all_issues['diff_collected'] = all_issues['sheet_collected_val'].fillna(0) - all_issues[
            'db_collected_val'].fillna(0)
        all_issues['diff_raw'] = all_issues['sheet_raw_val'].fillna(0) - all_issues['db_raw_val'].fillna(0)
        all_issues['diff_accuracy'] = all_issues['sheet_accuracy'].fillna(0) - all_issues['db_accuracy'].fillna(0)

        output_cols = [
            'company_seller_used_id', 'day',
            'sheet_collected_val', 'db_collected_val', 'diff_collected',
            'sheet_raw_val', 'db_raw_val', 'diff_raw',
            'sheet_accuracy', 'db_accuracy', 'diff_accuracy',
            'sheet_flag', 'db_flag', '_merge'
        ]
        all_issues[output_cols].to_csv("reconciliation_discrepancies.csv", index=False)
        print("\n📄 Detailed discrepancy rows saved to file: `reconciliation_discrepancies.csv`")
    else:
        print("\n🎉 SUCCESS! All 4 metrics for Active Sellers on Google Sheet and DuckDB match 100%!")


if __name__ == "__main__":
    run_reconciliation()