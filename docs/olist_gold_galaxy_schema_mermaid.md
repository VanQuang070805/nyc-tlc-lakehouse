# Olist Gold Star Schema — Mermaid cho draw.io

Sơ đồ này dùng **một fact duy nhất là `fact_order_item`**. `order_status` là degenerate dimension nằm trực tiếp trong fact; không có `fact_order` và không có bảng `dim_order_status`.

> Cách dùng: mở **draw.io / diagrams.net** → **Arrange** → **Insert** → **Advanced** → **Mermaid** → dán toàn bộ khối mã bên dưới.

```mermaid
erDiagram
    DIM_DATE ||--o{ FACT_ORDER_ITEM : "purchase_date_key"
    DIM_DATE ||--o{ FACT_ORDER_ITEM : "delivered_date_key"

    DIM_CUSTOMER ||--o{ FACT_ORDER_ITEM : "customer_key"
    DIM_PRODUCT ||--o{ FACT_ORDER_ITEM : "product_key"
    DIM_SELLER ||--o{ FACT_ORDER_ITEM : "seller_key"

    DIM_DATE {
        int date_key PK "20260706"
        date date "2026-07-06"
        varchar day_of_week "Monday"
        varchar month_name "January"
        int month "7"
        int year "2026"
        int quarter_number "3"
        varchar quarter_year "Q3 2026"
        boolean is_holiday "false"
        timestamp created_at "2026-07-06 00:00:00"
        timestamp updated_at "2026-07-06 00:00:00"
    }

    DIM_CUSTOMER {
        bigint customer_key PK "1001"
        varchar customer_id "9ef432eb6251297304e76186b10a928d"
        varchar customer_unique_id UK "3442f8959a84dea7ee197c632cb2df15"
        varchar customer_city "sao paulo"
        varchar customer_state "SP"
        double customer_lat "-23.550520"
        double customer_longti "-46.633308"
        timestamp created_at "2017-01-15 08:42:10"
        timestamp updated_at "2017-01-15 09:00:00"
        date effective_date "2017-01-15"
        date expiry_date "9999-12-31"
        boolean is_current "true"
    }

    DIM_PRODUCT {
        bigint product_key PK "1001"
        varchar product_id UK "1e9e8ef04dbcff4541ed26657ea517e5"
        varchar product_category_name "beleza_saude"
        varchar product_category_name_english "health_beauty"
        decimal product_weight_g "225.00"
        decimal product_length_cm "16.00"
        decimal product_height_cm "10.00"
        decimal product_width_cm "14.00"
    }

    DIM_SELLER {
        bigint seller_key PK "1001"
        varchar seller_id UK "0241d4d5d36f5c3e4879c1dfd44543c8"
        varchar seller_city "sao paulo"
        varchar seller_state "SP"
        double seller_lat "-23.550520"
        double seller_longitude "-46.633308"
    }

    FACT_ORDER_ITEM {
        bigint order_item_key PK "90001"
        varchar order_id "e481f51cbdc54678b7cc49136f2d6af7"
        int order_item_id "1"
        bigint customer_key FK "1001"
        int purchase_date_key FK "order date: 20171002"
        int delivered_date_key FK "order delivery: 20171010"
        bigint product_key FK "1001"
        bigint seller_key FK "1001"
        varchar order_status "delivered"
        decimal price "29.99"
        decimal freight_value "8.72"
        decimal item_total "38.71"
        tinyint review_score "4"
        int delivery_days "8"
        int delivery_delay_days "-2"
        boolean is_delivered "true"
        boolean is_late_delivery "false"
        timestamp shipping_limit_date "item ship deadline: 2017-10-06 11:07:15"
    }
```

## Quy tắc dùng mô hình

- `FACT_ORDER_ITEM`: một dòng cho một cặp `order_id` + `order_item_id`; dùng cho doanh thu theo product, seller và trạng thái đơn.
- `purchase_date_key`, `delivered_date_key`, `order_status`, `review_score`, `delivery_days`, `delivery_delay_days`, `is_delivered` và `is_late_delivery` có grain đơn hàng nên sẽ lặp lại trên các item thuộc cùng một `order_id`.
- `shipping_limit_date` có trong nguồn `order_items`: đây là hạn seller phải bàn giao item cho đơn vị vận chuyển, không phải ngày vận chuyển thực tế.
- Khi đếm số đơn theo trạng thái, phải dùng `COUNT(DISTINCT order_id)` để không đếm lặp một đơn có nhiều item.
- `item_total = price + freight_value`. Không đưa `payment_value` vào fact item vì payment có grain đơn hàng; join trực tiếp payment vào item có thể làm sai tổng tiền.
