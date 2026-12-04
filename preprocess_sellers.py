import os
import pandas as pd
import gspread
from dotenv import load_dotenv
from google.oauth2.service_account import Credentials

load_dotenv()

MASTER_CSV_FILE = "Account Input - seller_scope.csv"
CLIENTS_SELLER_DIR = "clients" if os.path.exists("clients") else "client"

GOOGLE_SHEETS_CREDENTIALS_FILE = os.getenv("GOOGLE_SHEETS_CREDENTIALS_FILE", "google_credentials.json")
GOOGLE_SHEET_ID = os.getenv("GOOGLE_SHEET_ID", "")
GOOGLE_SHEET_TAB = os.getenv("GOOGLE_SHEET_TAB", "seller_scope")
HEADER_ROW_INDEX = 2  # Header nằm ở dòng thứ 3 (index 2)
GSHEET_SCOPES = ["https://www.googleapis.com/auth/spreadsheets.readonly"]

# ==========================================
# ⚙️ CẤU HÌNH MẢNG COMPANY THỦ CÔNG (MANUAL ARRAY)
# ==========================================
TARGET_COMPANIES = [
    "stream_empire",
    "unilever_vn",
    # "ada",
    "abbott",
    "shiseido",
    "marico",
    "wd40_apac",
    "mars",
    "mars_wrigley",
    "reckitt_benckiser",
    "darlie",
    "del_monte",
    "loreal_group_ph",
    "inova_pharma",
    "medela",
    "nestle_aoa",
    "nestle_ph"
    # Thêm các company khác vào đây tùy ý bạn
]


def load_master_from_gsheet(
    sheet_id=GOOGLE_SHEET_ID,
    tab_name=GOOGLE_SHEET_TAB,
    credentials_file=GOOGLE_SHEETS_CREDENTIALS_FILE,
    header_row=HEADER_ROW_INDEX,
):
    """Đọc dữ liệu từ Google Sheet và trả về DataFrame với header ở dòng chỉ định."""
    if not os.path.exists(credentials_file):
        raise FileNotFoundError(f"Không tìm thấy file credentials Google Sheets [{credentials_file}].")

    creds = Credentials.from_service_account_file(credentials_file, scopes=GSHEET_SCOPES)
    client = gspread.authorize(creds)
    spreadsheet = client.open_by_key(sheet_id)
    worksheet = spreadsheet.worksheet(tab_name)
    rows = worksheet.get_all_values()

    if len(rows) <= header_row:
        return pd.DataFrame()

    headers = rows[header_row]
    data_rows = rows[header_row + 1:]
    return pd.DataFrame(data_rows, columns=headers)


def preprocess_master_csv(
    master_csv_path=MASTER_CSV_FILE,
    target_companies=TARGET_COMPANIES,
    sheet_id=GOOGLE_SHEET_ID,
    tab_name=GOOGLE_SHEET_TAB,
    credentials_file=GOOGLE_SHEETS_CREDENTIALS_FILE,
):
    """
    Đọc dữ liệu Master (ưu tiên từ Google Sheet nếu có GOOGLE_SHEET_ID, ngược lại đọc từ CSV),
    lọc theo mảng company và Active selling == TRUE,
    sau đó tự động sinh các file CSV client riêng lẻ với 2 cột: seller_id, seller_name.
    """
    try:
        if sheet_id:
            print(f"🌐 Đang đọc dữ liệu từ Google Sheet [{sheet_id}] (tab: {tab_name})...", flush=True)
            df_master = load_master_from_gsheet(
                sheet_id=sheet_id,
                tab_name=tab_name,
                credentials_file=credentials_file,
            )
            if df_master.empty:
                print("⚠️ Google Sheet không có dữ liệu hoặc thiếu dòng header.", flush=True)
                return False
        else:
            if not os.path.exists(master_csv_path):
                print(f"⚠️ Không tìm thấy file Master CSV [{master_csv_path}], bỏ qua bước pre-processing.", flush=True)
                return False
            # Đọc file master CSV với header nằm ở dòng thứ 3 (index 2)
            df_master = pd.read_csv(master_csv_path, header=HEADER_ROW_INDEX)

        # Chuẩn hóa tên cột và loại bỏ cột trùng tên (giữ cột đầu tiên giống pd.read_csv)
        df_master.columns = [str(c).strip().lower() for c in df_master.columns]
        df_master = df_master.loc[:, ~df_master.columns.duplicated(keep="first")].copy()

        if 'company' not in df_master.columns or 'seller_used_id' not in df_master.columns or 'active selling' not in df_master.columns:
            print("⚠️ File Master CSV thiếu các cột bắt buộc (company, seller_used_id, active selling).", flush=True)
            return False

        # Lọc theo mảng target_companies (không phân biệt hoa thường)
        target_lower = [str(c).strip().lower() for c in target_companies]
        df_filtered = df_master[df_master['company'].str.strip().str.lower().isin(target_lower)].copy()

        # Lọc theo điều kiện Active selling == TRUE (hỗ trợ cả boolean True lẫn chuỗi 'TRUE'/'true')
        active_mask = df_filtered['active selling'].astype(str).str.strip().str.upper() == 'TRUE'
        df_filtered = df_filtered[active_mask]

        if df_filtered.empty:
            print("⚠️ Không có seller nào thỏa mãn điều kiện lọc từ Master CSV.", flush=True)
            return False

        os.makedirs(CLIENTS_SELLER_DIR, exist_ok=True)

        # Nhóm theo từng company để xuất file CSV riêng lẻ
        grouped = df_filtered.groupby('company')
        for company_name, group in grouped:
            c_name_str = str(company_name).strip()

            out_rows = []
            for _, row in group.iterrows():
                seller_id = str(row['seller_used_id']).strip()
                seller_name = str(row['seller_name']).strip() if 'seller_name' in group.columns and pd.notna(
                    row['seller_name']) else ""
                if seller_id and seller_id.lower() != 'nan':
                    out_rows.append({'seller_id': seller_id, 'seller_name': seller_name})

            if out_rows:
                df_out = pd.DataFrame(out_rows)
                out_path = os.path.join(CLIENTS_SELLER_DIR, f"{c_name_str}.csv")
                df_out.to_csv(out_path, index=False, encoding='utf-8-sig')
                print(f"  📁 Đã tự động tạo/cập nhật file CSV cho client [{c_name_str}]: {len(df_out)} active sellers.",
                      flush=True)

        return True
    except Exception as e:
        print(f"❌ Lỗi trong quá trình chạy pre-processing master CSV: {e}", flush=True)
        import traceback
        traceback.print_exc()
        return False


if __name__ == "__main__":
    preprocess_master_csv()