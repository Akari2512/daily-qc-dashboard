import os
import io
import duckdb
import pandas as pd

CACHE_FILE = "qc_local_cache.duckdb"
OUTPUT_DIR = "client_exports"


def generate_excel_bytes_for_client(df_client, company_name):
    """Tạo file Excel chuẩn template đồng bộ các tab database và tab raw cho 1 client cụ thể trong memory (BytesIO)."""
    output = io.BytesIO()

    # Kết nối DuckDB để thực thi queries/raw.sql
    con = duckdb.connect(CACHE_FILE, read_only=True)

    with pd.ExcelWriter(output, engine='openpyxl') as writer:

        def format_day(data_df):
            if 'day' in data_df.columns:
                data_df['day'] = pd.to_datetime(data_df['day']).dt.strftime('%Y-%m-%d')
            return data_df

        # --- 1. Tab: sales_api database ---
        df_api = df_client[df_client['source'] == 'item'].copy()
        if not df_api.empty:
            pivoted = df_api.pivot_table(
                index=['company_seller_used_id', 'day', 'source'],
                columns='metric_name',
                values='collected_val',
                aggfunc='sum'
            ).reset_index()

            col_map = {}
            for c in pivoted.columns:
                if 'Quantity' in str(c): col_map[c] = 'quantity'
                if 'Revenue' in str(c): col_map[c] = 'revenue'
            pivoted = pivoted.rename(columns=col_map)

            if 'quantity' not in pivoted.columns: pivoted['quantity'] = 0
            if 'revenue' not in pivoted.columns: pivoted['revenue'] = 0

            pivoted['# day_has_data'] = pivoted.apply(
                lambda r: 1 if (pd.notna(r['quantity']) and r['quantity'] > 0) or (
                            pd.notna(r['revenue']) and r['revenue'] > 0) else 0,
                axis=1
            )
            pivoted['pageview_sku'] = None
            pivoted['pageview_seller'] = None
            pivoted['version'] = 'v4'

            sheet_df = pivoted[[
                'company_seller_used_id', 'day', 'source', '# day_has_data',
                'quantity', 'revenue', 'pageview_sku', 'pageview_seller', 'version'
            ]]
            format_day(sheet_df).sort_values(by=['day', 'company_seller_used_id'], ascending=[False, True]).to_excel(
                writer, sheet_name='sales_api database', index=False)

        # --- 2. Tab: sales_sku database ---
        df_sku_sales = df_client[df_client['source'] == 'export_sku_sales'].copy()
        if not df_sku_sales.empty:
            pivoted = df_sku_sales.pivot_table(
                index=['company_seller_used_id', 'day', 'source'],
                columns='metric_name',
                values='collected_val',
                aggfunc='sum'
            ).reset_index()

            col_map = {}
            for c in pivoted.columns:
                if 'Quantity' in str(c): col_map[c] = 'quantity'
                if 'Revenue' in str(c): col_map[c] = 'revenue'
            pivoted = pivoted.rename(columns=col_map)

            if 'quantity' not in pivoted.columns: pivoted['quantity'] = 0
            if 'revenue' not in pivoted.columns: pivoted['revenue'] = 0

            pivoted['# day_has_data'] = pivoted.apply(
                lambda r: 1 if (pd.notna(r['quantity']) and r['quantity'] > 0) or (
                            pd.notna(r['revenue']) and r['revenue'] > 0) else 0,
                axis=1
            )
            pivoted['pageview_sku'] = None
            pivoted['pageview_seller'] = None
            pivoted['version'] = 'v4'

            sheet_df = pivoted[[
                'company_seller_used_id', 'day', 'source', '# day_has_data',
                'quantity', 'revenue', 'pageview_sku', 'pageview_seller', 'version'
            ]]
            format_day(sheet_df).sort_values(by=['day', 'company_seller_used_id'], ascending=[False, True]).to_excel(
                writer, sheet_name='sales_sku database', index=False)

        # --- 3. Tab: sales_seller database ---
        df_seller_sales = df_client[df_client['source'] == 'export_seller_sales'].copy()
        if not df_seller_sales.empty:
            pivoted = df_seller_sales.pivot_table(
                index=['company_seller_used_id', 'day', 'source'],
                columns='metric_name',
                values='collected_val',
                aggfunc='sum'
            ).reset_index()

            col_map = {}
            for c in pivoted.columns:
                if 'Quantity' in str(c): col_map[c] = 'quantity'
                if 'Revenue' in str(c): col_map[c] = 'revenue'
            pivoted = pivoted.rename(columns=col_map)

            if 'quantity' not in pivoted.columns: pivoted['quantity'] = 0
            if 'revenue' not in pivoted.columns: pivoted['revenue'] = 0

            pivoted['# day_has_data'] = pivoted.apply(
                lambda r: 1 if (pd.notna(r['quantity']) and r['quantity'] > 0) or (
                            pd.notna(r['revenue']) and r['revenue'] > 0) else 0,
                axis=1
            )
            pivoted['pageview_sku'] = None
            pivoted['pageview_seller'] = None
            pivoted['version'] = 'v4'

            sheet_df = pivoted[[
                'company_seller_used_id', 'day', 'source', '# day_has_data',
                'quantity', 'revenue', 'pageview_sku', 'pageview_seller', 'version'
            ]]
            format_day(sheet_df).sort_values(by=['day', 'company_seller_used_id'], ascending=[False, True]).to_excel(
                writer, sheet_name='sales_seller database', index=False)

        # --- 4. Tab: traffic_sku database ---
        df_sku_traffic = df_client[df_client['source'] == 'export_sku_traffic'].copy()
        if not df_sku_traffic.empty:
            pivoted = df_sku_traffic.pivot_table(
                index=['company_seller_used_id', 'day', 'source'],
                columns='metric_name',
                values='collected_val',
                aggfunc='sum'
            ).reset_index()

            col_map = {}
            for c in pivoted.columns:
                if 'Page View' in str(c): col_map[c] = 'pageview_sku'
                if 'Unique Visitor' in str(c) or 'Visitor' in str(c): col_map[c] = 'visitor_sku'
            pivoted = pivoted.rename(columns=col_map)

            if 'pageview_sku' not in pivoted.columns: pivoted['pageview_sku'] = 0
            if 'visitor_sku' not in pivoted.columns: pivoted['visitor_sku'] = 0

            pivoted['# day_has_data'] = pivoted.apply(
                lambda r: 1 if (pd.notna(r['pageview_sku']) and r['pageview_sku'] > 0) or (
                            pd.notna(r['visitor_sku']) and r['visitor_sku'] > 0) else 0,
                axis=1
            )
            pivoted['quantity'] = None
            pivoted['revenue'] = None
            pivoted['pageview_seller'] = None
            pivoted['version'] = 'v4'

            sheet_df = pivoted[[
                'company_seller_used_id', 'day', 'source', '# day_has_data',
                'quantity', 'revenue', 'pageview_sku', 'pageview_seller', 'visitor_sku', 'version'
            ]]
            format_day(sheet_df).sort_values(by=['day', 'company_seller_used_id'], ascending=[False, True]).to_excel(
                writer, sheet_name='traffic_sku database', index=False)

        # --- 5. Tab: traffic_seller database ---
        df_seller_traffic = df_client[df_client['source'] == 'export_seller_traffic'].copy()
        if not df_seller_traffic.empty:
            pivoted = df_seller_traffic.pivot_table(
                index=['company_seller_used_id', 'day', 'source'],
                columns='metric_name',
                values='collected_val',
                aggfunc='sum'
            ).reset_index()

            col_map = {}
            for c in pivoted.columns:
                if 'Page View' in str(c): col_map[c] = 'pageview_seller'
                if 'Unique Visitor' in str(c) or 'Visitor' in str(c): col_map[c] = 'visitor_seller'
            pivoted = pivoted.rename(columns=col_map)

            if 'pageview_seller' not in pivoted.columns: pivoted['pageview_seller'] = 0
            if 'visitor_seller' not in pivoted.columns: pivoted['visitor_seller'] = 0

            pivoted['# day_has_data'] = pivoted.apply(
                lambda r: 1 if (pd.notna(r['pageview_seller']) and r['pageview_seller'] > 0) or (
                            pd.notna(r['visitor_seller']) and r['visitor_seller'] > 0) else 0,
                axis=1
            )
            pivoted['quantity'] = None
            pivoted['revenue'] = None
            pivoted['pageview_sku'] = None
            pivoted['version'] = 'v4'

            sheet_df = pivoted[[
                'company_seller_used_id', 'day', 'source', '# day_has_data',
                'quantity', 'revenue', 'pageview_sku', 'pageview_seller', 'visitor_seller', 'version'
            ]]
            format_day(sheet_df).sort_values(by=['day', 'company_seller_used_id'], ascending=[False, True]).to_excel(
                writer, sheet_name='traffic_seller database', index=False)

        # --- 6. Tab: raw (Sử dụng queries/raw.sql truyền tham số an toàn hoặc fallback pandas) ---
        raw_sql_path = os.path.join("queries", "raw.sql")
        df_raw_client = pd.DataFrame()

        if not df_client.empty:
            if os.path.exists(raw_sql_path):
                try:
                    with open(raw_sql_path, "r", encoding="utf-8") as f:
                        raw_query = f.read()
                    df_raw_full = con.execute(raw_query, {"company_name": company_name}).fetchdf()
                    df_raw_client = df_raw_full.copy()
                except Exception as e:
                    try:
                        with open(raw_sql_path, "r", encoding="utf-8") as f:
                            raw_query = f.read()
                        raw_query_replaced = raw_query.replace(":company_name", f"'{company_name}'")
                        df_raw_full = con.execute(raw_query_replaced).fetchdf()
                        df_raw_client = df_raw_full.copy()
                    except Exception as e2:
                        pass

            if df_raw_client.empty:
                raw_metrics_df = df_client[df_client['raw_val'].notna()].copy()
                if not raw_metrics_df.empty:
                    pivoted_raw = raw_metrics_df.pivot_table(
                        index=['company_seller_used_id', 'day'],
                        columns='metric_name',
                        values='raw_val',
                        aggfunc='sum'
                    ).reset_index()

                    raw_col_map = {}
                    for c in pivoted_raw.columns:
                        c_str = str(c).lower()
                        if 'quantity' in c_str:
                            raw_col_map[c] = 'quantity'
                        elif 'revenue' in c_str:
                            raw_col_map[c] = 'revenue'
                        elif 'traffic sku' in c_str or ('page view' in c_str and 'sku' in c_str):
                            raw_col_map[c] = 'pageview_sku'
                        elif 'traffic seller' in c_str or ('page view' in c_str and 'seller' in c_str):
                            raw_col_map[c] = 'pageview_seller'

                    pivoted_raw = pivoted_raw.rename(columns=raw_col_map)
                    pivoted_raw = pivoted_raw.loc[:, ~pivoted_raw.columns.duplicated()]

                    for col in ['quantity', 'revenue', 'pageview_sku', 'pageview_seller']:
                        if col not in pivoted_raw.columns:
                            pivoted_raw[col] = 0
                        else:
                            pivoted_raw[col] = pivoted_raw[col].fillna(0)

                    check_cols = ['quantity', 'revenue', 'pageview_sku', 'pageview_seller']
                    has_data_mask = (pivoted_raw[check_cols] > 0).any(axis=1)
                    pivoted_raw['# days have data'] = has_data_mask.astype(int)

                    df_raw_client = pivoted_raw[[
                        'company_seller_used_id', 'day', '# days have data',
                        'quantity', 'revenue', 'pageview_sku', 'pageview_seller'
                    ]]

            if not df_raw_client.empty:
                expected_cols = ['company_seller_used_id', 'day', '# days have data', 'quantity', 'revenue',
                                 'pageview_sku', 'pageview_seller']
                for col in expected_cols:
                    if col not in df_raw_client.columns:
                        df_raw_client[col] = 0

                sheet_raw_df = df_raw_client[expected_cols].copy()
                format_day(sheet_raw_df).sort_values(by=['day', 'company_seller_used_id'],
                                                     ascending=[False, True]).to_excel(writer, sheet_name='raw',
                                                                                       index=False)

    con.close()
    output.seek(0)
    return output.getvalue()


def export_qc_to_excel():
    if not os.path.exists(CACHE_FILE):
        print(f"❌ Không tìm thấy file cache '{CACHE_FILE}'.")
        return
    con = duckdb.connect(CACHE_FILE, read_only=True)
    df = con.execute("SELECT * FROM qc_accuracy_daily").fetchdf()
    con.close()
    if df.empty:
        return
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    for company_name, df_client in df.groupby('company_name'):
        excel_bytes = generate_excel_bytes_for_client(df_client, company_name)
        output_excel = os.path.join(OUTPUT_DIR, f"{company_name}_qc_export.xlsx")
        with open(output_excel, "wb") as f:
            f.write(excel_bytes)
        print(f"✔️ Đã xuất: {output_excel}")


if __name__ == "__main__":
    export_qc_to_excel()