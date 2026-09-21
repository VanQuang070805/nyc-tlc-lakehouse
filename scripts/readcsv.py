"""
Script gộp bộ dataset Olist (9 file CSV) thành 1 file Excel (.xlsx),
mỗi file CSV sẽ là một tab (sheet) riêng.

Cách dùng:
    1. Cài thư viện cần thiết (nếu chưa có):
         pip install pandas openpyxl
    2. Đặt các file CSV Olist vào một thư mục, ví dụ: ./data
    3. Sửa biến FOLDER_PATH bên dưới cho đúng đường dẫn của bạn
    4. Chạy: python merge_olist_csv_to_excel.py
"""

import pandas as pd
import os

# ====== CẤU HÌNH ======
FOLDER_PATH = r"D:\DataEngineering\olist-lakehouse\src"                 # Thư mục chứa 9 file CSV Olist
OUTPUT_FILE = "olist_merged.xlsx"       # Tên file Excel kết quả
ENCODING = "utf-8"                      # Đổi thành "utf-8-sig" nếu bị lỗi font

# Ánh xạ: tên file CSV -> tên tab mong muốn (ngắn gọn, dễ đọc, <=31 ký tự)
FILE_TO_SHEET = {
    "olist_customers_dataset.csv": "customers",
    "olist_orders_dataset.csv": "orders",
    "olist_order_items_dataset.csv": "order_items",
    "olist_order_payments_dataset.csv": "order_payments",
    "olist_order_reviews_dataset.csv": "order_reviews",
    "olist_products_dataset.csv": "products",
    "olist_sellers_dataset.csv": "sellers",
    "olist_geolocation_dataset.csv": "geolocation",
    "product_category_name_translation.csv": "category_translation",
}


def safe_sheet_name(name: str) -> str:
    """Đảm bảo tên tab hợp lệ với Excel: <=31 ký tự, không chứa ký tự cấm."""
    invalid_chars = ["\\", "/", "?", "*", "[", "]", ":"]
    for ch in invalid_chars:
        name = name.replace(ch, "_")
    return name[:31]


def main():
    output_path = os.path.join(FOLDER_PATH, OUTPUT_FILE)

    if not os.path.isdir(FOLDER_PATH):
        print(f"Không tìm thấy thư mục: {FOLDER_PATH}")
        return

    found_files = []
    missing_files = []

    for filename in FILE_TO_SHEET:
        full_path = os.path.join(FOLDER_PATH, filename)
        if os.path.exists(full_path):
            found_files.append(filename)
        else:
            missing_files.append(filename)

    if missing_files:
        print("⚠️  Không tìm thấy các file sau (sẽ bỏ qua):")
        for f in missing_files:
            print("   -", f)
        print()

    if not found_files:
        print("Không tìm thấy file CSV Olist nào trong thư mục. Kiểm tra lại FOLDER_PATH.")
        return

    print(f"Bắt đầu gộp {len(found_files)} file CSV...\n")

    used_sheet_names = set()

    with pd.ExcelWriter(output_path, engine="openpyxl") as writer:
        for filename in found_files:
            full_path = os.path.join(FOLDER_PATH, filename)
            sheet_name = safe_sheet_name(FILE_TO_SHEET[filename])

            # Tránh trùng tên tab (phòng trường hợp có file lạ trùng tên sau khi cắt)
            base_name = sheet_name
            counter = 1
            while sheet_name in used_sheet_names:
                suffix = f"_{counter}"
                sheet_name = base_name[: 31 - len(suffix)] + suffix
                counter += 1
            used_sheet_names.add(sheet_name)

            try:
                df = pd.read_csv(full_path, encoding=ENCODING)
            except UnicodeDecodeError:
                print(f"   ⚠️  Lỗi encoding ở {filename}, thử lại với utf-8-sig...")
                df = pd.read_csv(full_path, encoding="utf-8-sig")

            df.to_excel(writer, sheet_name=sheet_name, index=False)
            print(f"   ✔ {filename:45s} -> tab '{sheet_name}' ({len(df):,} dòng, {len(df.columns)} cột)")

    print(f"\n✅ Hoàn tất! File kết quả: {output_path}")


if __name__ == "__main__":
    main()
