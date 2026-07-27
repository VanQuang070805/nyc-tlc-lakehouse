# Data quality

Các nhóm kiểm tra chính:

- Completeness: đủ 12 tháng, đủ cột bắt buộc, không thiếu dữ liệu vượt ngưỡng.
- Validity: kiểu dữ liệu, pickup/dropoff hợp lệ, fare và distance không âm.
- Uniqueness: kiểm tra khóa tự nhiên hoặc dấu hiệu duplicate theo định danh chuyến.
- Consistency: tổng hợp theo tháng khớp giữa Bronze, Silver và Gold.
- Referential integrity: mã zone trong chuyến phải khớp bảng `taxi_zone`.

Quy tắc chặn phát hành: lỗi schema, thiếu tháng, lệch reconciliation nghiêm trọng hoặc vi phạm khóa tham chiếu phải dừng Gold/Power BI.
