# Olist Gold Layer — Data Dictionary

Tài liệu mô tả schema Gold theo mô hình star schema hiện tại:

```text
dim_date
dim_customer
dim_seller
dim_product
fact_order_item
```

## Quy ước khóa và kiểu dữ liệu

| Ký hiệu | Ý nghĩa |
|---|---|
| PK | Primary Key — khóa chính, duy nhất trong bảng. |
| SK | Surrogate Key — khóa kỹ thuật tự sinh trong warehouse. |
| FK | Foreign Key — khóa liên kết từ fact đến dimension. |
| NK | Natural/Business Key — mã nghiệp vụ có trong dữ liệu Olist. |
| DD | Degenerate Dimension — mã nghiệp vụ đặt trực tiếp trong fact, không có dimension riêng. |

Các kiểu bên dưới ưu tiên DuckDB SQL. Cột `Iceberg type` là kiểu tương ứng khi bảng được lưu bằng Apache Iceberg.

| DuckDB | Iceberg | Dùng cho |
|---|---|---|
| `BIGINT` | `long` | Surrogate key lớn. |
| `INTEGER`, `TINYINT`, `SMALLINT` | `int` | Số nguyên; Iceberg chuẩn hóa số nguyên nhỏ thành `int`. |
| `VARCHAR` | `string` | ID nguồn, tên, thành phố, trạng thái. |
| `DECIMAL(p,s)` | `decimal(p,s)` | Tiền tệ, số thập phân cần chính xác. |
| `DATE` | `date` | Ngày không có giờ. |
| `TIMESTAMP` | `timestamp` | Ngày giờ không kèm timezone. |
| `BOOLEAN` | `boolean` | Cờ đúng/sai. |
| `DOUBLE` | `double` | Latitude/longitude. |

---

## 1. `dim_date`

**Mục đích:** Dimension ngày dùng lại cho nhiều vai trò: ngày đặt hàng (`purchase_date_key`) và ngày giao hàng (`delivered_date_key`).

**Grain:** Một dòng cho một ngày lịch.

| Thuộc tính | Ý nghĩa | Khóa / quy tắc | DuckDB type | Iceberg type | Ví dụ khi lưu |
|---|---|---|---|---|---|
| `date_key` | Khóa ngày dạng `YYYYMMDD`. | PK, SK | `INTEGER` | `int` | `20260401` |
| `date` | Giá trị ngày đầy đủ. | Bắt buộc, unique | `DATE` | `date` | `DATE '2026-04-01'` |
| `day_of_week` | Tên thứ trong tuần. | Thuộc tính mô tả | `VARCHAR` | `string` | `'Monday'` |
| `month_name` | Tên tháng hiển thị. | Thuộc tính mô tả | `VARCHAR` | `string` | `'April'` |
| `month` | Tháng trong năm. | 1–12 | `INTEGER` | `int` | `4` |
| `year` | Năm lịch. | Thuộc tính mô tả | `INTEGER` | `int` | `2026` |
| `quarter_number` | Số quý trong năm. | 1–4 | `INTEGER` | `int` | `3` |
| `quarter_year` | Nhãn quý và năm. | Định dạng `Qn YYYY` | `VARCHAR` | `string` | `'Q3 2026'` |
| `is_holiday` | Có phải ngày nghỉ lễ hay không. | Cờ nghiệp vụ | `BOOLEAN` | `boolean` | `FALSE` |
| `created_at` | Thời điểm tạo bản ghi. | Bắt buộc | `TIMESTAMP` | `timestamp` | `TIMESTAMP '2026-04-01 00:00:00'` |
| `updated_at` | Thời điểm cập nhật gần nhất. | Bắt buộc | `TIMESTAMP` | `timestamp` | `TIMESTAMP '2026-04-01 00:00:00'` |

Ví dụ một dòng:

```text
date_key=20260706 | date=2026-07-06 | day_of_week='Monday' | month_name='July' | month=7 | year=2026 | quarter_number=3 | quarter_year='Q3 2026' | is_holiday=false
```

---

## 2. `dim_customer`

**Mục đích:** Lưu thông tin khách hàng thực tế để phân tích mua lại, phân khúc và địa lý.

**Grain:** Một dòng cho một phiên bản thông tin của `customer_unique_id` theo SCD Type 2.

> `customer_unique_id` là mã nhận diện khách hàng thực tế qua nhiều đơn. `customer_id` là mã theo từng đơn hàng, được giữ lại để audit/truy vết nguồn nhưng không phải unique business key của dimension.

> Quy tắc SCD2: không đưa `customer_id` vào tập cột so sánh thay đổi. Olist có thể sinh `customer_id` khác cho mỗi đơn của cùng một `customer_unique_id`; dùng nó để detect SCD2 sẽ tạo phiên bản dimension mới không cần thiết.

| Thuộc tính | Ý nghĩa | Khóa / quy tắc | DuckDB type | Iceberg type | Ví dụ khi lưu |
|---|---|---|---|---|---|
| `customer_key` | Khóa kỹ thuật warehouse. | PK, SK | `BIGINT` | `long` | `1001` |
| `customer_id` | Mã customer gắn với một đơn hàng ở nguồn Olist. | Source ID; không unique theo khách thực tế | `VARCHAR` | `string` | `'9ef432eb6251297304e76186b10a928d'` |
| `customer_unique_id` | Mã khách hàng thực tế của Olist. | NK, unique | `VARCHAR` | `string` | `'3442f8959a84dea7ee197c632cb2df15'` |
| `customer_city` | Thành phố khách hàng. | Thuộc tính địa lý | `VARCHAR` | `string` | `'sao paulo'` |
| `customer_state` | Bang của khách hàng. | Thuộc tính địa lý | `VARCHAR` | `string` | `'SP'` |
| `customer_lat` | Vĩ độ khách hàng. | Có thể `NULL`; có thể âm | `DOUBLE` | `double` | `-23.550520` |
| `customer_longti` | Kinh độ khách hàng. | Có thể `NULL`; có thể âm | `DOUBLE` | `double` | `-46.633308` |
| `created_at` | Thời điểm tạo bản ghi dimension. | Audit timestamp | `TIMESTAMP` | `timestamp` | `TIMESTAMP '2017-01-15 08:42:10'` |
| `updated_at` | Thời điểm ETL cập nhật bản ghi. | Audit timestamp | `TIMESTAMP` | `timestamp` | `TIMESTAMP '2017-01-15 09:00:00'` |
| `effective_date` | Ngày bắt đầu hiệu lực của phiên bản SCD2. | SCD Type 2 | `DATE` | `date` | `DATE '2017-01-15'` |
| `expiry_date` | Ngày hết hiệu lực của phiên bản SCD2. | SCD Type 2; có thể `NULL` nếu còn hiệu lực | `DATE` | `date` | `DATE '9999-12-31'` |
| `is_current` | Cờ xác định phiên bản SCD2 hiện hành. | SCD Type 2 | `BOOLEAN` | `boolean` | `TRUE` |

Ví dụ một dòng:

```text
customer_key=1001 | customer_id='9ef432eb6251297304e76186b10a928d'
customer_unique_id='3442f8959a84dea7ee197c632cb2df15' | customer_state='SP'
customer_lat=-23.550520 | customer_longti=-46.633308 | is_current=true
```

---

## 3. `dim_seller`

**Mục đích:** Lưu thông tin seller để phân tích doanh thu, hiệu suất giao hàng và phân bố theo vị trí địa lý.

**Grain:** Một dòng cho một `seller_id`.

| Thuộc tính | Ý nghĩa | Khóa / quy tắc | DuckDB type | Iceberg type | Ví dụ khi lưu |
|---|---|---|---|---|---|
| `seller_key` | Khóa kỹ thuật warehouse. | PK, SK | `BIGINT` | `long` | `1001` |
| `seller_id` | Mã seller nguồn Olist. | NK, unique | `VARCHAR` | `string` | `'0241d4d5d36f5c3e4879c1dfd44543c8'` |
| `seller_city` | Thành phố seller. | Thuộc tính địa lý | `VARCHAR` | `string` | `'sao paulo'` |
| `seller_state` | Bang seller. | Mã bang 2 ký tự | `VARCHAR(2)` | `string` | `'SP'` |
| `seller_lat` | Vĩ độ vị trí seller, tra cứu từ bảng geolocation sau khi tổng hợp theo seller. | Có thể âm hoặc `NULL` | `DOUBLE` | `double` | `-23.550520` |
| `seller_longitude` | Kinh độ vị trí seller, tra cứu từ bảng geolocation sau khi tổng hợp theo seller. | Có thể âm hoặc `NULL` | `DOUBLE` | `double` | `-46.633308` |

Ví dụ một dòng:

```text
seller_key=1001 | seller_id='0241d4d5d36f5c3e4879c1dfd44543c8' | seller_lat=-23.550520 | seller_longitude=-46.633308
```

---

## 4. `dim_product`

**Mục đích:** Lưu đặc tính sản phẩm để phân tích doanh thu, danh mục, rating và kích thước/khối lượng.

**Grain:** Một dòng cho một `product_id`.

| Thuộc tính | Ý nghĩa | Khóa / quy tắc | DuckDB type | Iceberg type | Ví dụ khi lưu |
|---|---|---|---|---|---|
| `product_key` | Khóa kỹ thuật warehouse. | PK, SK | `BIGINT` | `long` | `1001` |
| `product_id` | Mã sản phẩm nguồn Olist. | NK, unique | `VARCHAR` | `string` | `'1e9e8ef04dbcff4541ed26657ea517e5'` |
| `product_category_name` | Tên danh mục gốc bằng tiếng Bồ Đào Nha. | Có thể `NULL` | `VARCHAR` | `string` | `'beleza_saude'` |
| `product_category_name_english` | Danh mục tiếng Anh từ bảng translation. | Có thể `NULL` | `VARCHAR` | `string` | `'health_beauty'` |
| `product_weight_g` | Khối lượng theo gram. | Có thể `NULL` | `DECIMAL(10,2)` | `decimal(10,2)` | `225.00` |
| `product_length_cm` | Chiều dài theo cm. | Có thể `NULL` | `DECIMAL(10,2)` | `decimal(10,2)` | `16.00` |
| `product_height_cm` | Chiều cao theo cm. | Có thể `NULL` | `DECIMAL(10,2)` | `decimal(10,2)` | `10.00` |
| `product_width_cm` | Chiều rộng theo cm. | Có thể `NULL` | `DECIMAL(10,2)` | `decimal(10,2)` | `14.00` |

Ví dụ một dòng:

```text
product_key=1001 | product_id='1e9e8ef04dbcff4541ed26657ea517e5' | category='health_beauty' | weight_g=225.00
```

---

## 5. `fact_order_item`

**Mục đích:** Fact trung tâm phục vụ phân tích doanh thu, sản phẩm, seller, khách hàng, trạng thái, giao hàng và review.

**Grain:** Một dòng cho một cặp `order_id + order_item_id`.

**Revenue rule:** `item_total = price + freight_value`.

| Thuộc tính | Ý nghĩa | Khóa / quy tắc | DuckDB type | Iceberg type | Ví dụ khi lưu |
|---|---|---|---|---|---|
| `order_item_key` | Khóa kỹ thuật của fact. | PK, SK | `BIGINT` | `long` | `5000001` |
| `order_id` | Mã đơn hàng nguồn. | DD; dùng nhóm và drill-through | `VARCHAR` | `string` | `'e481f51cbdc54678b7cc49136f2d6af7'` |
| `order_item_id` | Số thứ tự item trong đơn hàng. | DD; unique cùng `order_id` | `INTEGER` | `int` | `1` |
| `purchase_date_key` | Ngày đặt hàng. | FK → `dim_date.date_key`; thuộc tính cấp order được lặp trên các item của cùng `order_id` | `INTEGER` | `int` | `20170926` |
| `delivered_date_key` | Ngày giao thực tế cho khách. | FK → `dim_date.date_key`; cấp order, được lặp trên các item cùng `order_id`; có thể `NULL` | `INTEGER` | `int` | `20171010` |
| `customer_key` | Khách hàng thực tế. | FK → `dim_customer.customer_key` | `BIGINT` | `long` | `1001` |
| `product_key` | Sản phẩm được mua. | FK → `dim_product.product_key` | `BIGINT` | `long` | `1001` |
| `seller_key` | Seller bán item. | FK → `dim_seller.seller_key` | `BIGINT` | `long` | `1001` |
| `order_status` | Trạng thái nguồn của đơn hàng, ví dụ `delivered`, `shipped`, `canceled`. | DD; thuộc tính order lặp lại theo các item cùng `order_id` | `VARCHAR` | `string` | `'delivered'` |
| `price` | Giá sản phẩm, không gồm freight. | Measure | `DECIMAL(12,2)` | `decimal(12,2)` | `29.99` |
| `freight_value` | Phí vận chuyển phân bổ cho item. | Measure | `DECIMAL(12,2)` | `decimal(12,2)` | `8.72` |
| `item_total` | Doanh thu item gồm phí vận chuyển. | Measure dẫn xuất: `price + freight_value` | `DECIMAL(12,2)` | `decimal(12,2)` | `38.71` |
| `review_score` | Điểm review của đơn hàng. | Measure; có thể `NULL`; cấp order được gắn cho item | `TINYINT` | `int` | `5` |
| `delivery_days` | Số ngày từ mua đến giao. | Measure dẫn xuất cấp order, lặp trên item; có thể `NULL` | `INTEGER` | `int` | `14` |
| `delivery_delay_days` | Số ngày giao trễ/sớm so với dự kiến. | Measure dẫn xuất cấp order, lặp trên item; có thể `NULL` | `INTEGER` | `int` | `-2` |
| `is_delivered` | Đơn đã giao thành công. | Cờ cấp order, lặp trên item | `BOOLEAN` | `boolean` | `TRUE` |
| `is_late_delivery` | Đơn giao muộn hơn dự kiến. | Cờ cấp order, lặp trên item | `BOOLEAN` | `boolean` | `FALSE` |
| `shipping_limit_date` | Hạn seller phải bàn giao item cho đơn vị vận chuyển. | Thuộc tính có trong `order_items`; không phải ngày vận chuyển thực tế; có thể `NULL` | `TIMESTAMP` | `timestamp` | `TIMESTAMP '2017-09-30 09:00:00'` |

Ví dụ một dòng:

```text
order_item_key=5000001 | order_id='e481f51cbdc54678b7cc49136f2d6af7' | order_item_id=1
customer_key=1001 | product_key=1001 | seller_key=1001
price=29.99 | freight_value=8.72 | item_total=38.71 | review_score=5
```

---

## Quy tắc modelling quan trọng

1. `product_key = 1001` và `seller_key = 1001` hoàn toàn hợp lệ vì chúng ở hai dimension khác nhau.
2. Không join trực tiếp `payment_value` vào `fact_order_item`: payment có grain theo `order_id`, còn fact có grain theo item. Giữ payment ở Silver để reconciliation hoặc phân bổ rõ ràng trước khi đưa vào Gold.
3. Không dùng `INTEGER` cho Olist ID hoặc ZIP prefix. Các giá trị như `customer_unique_id`, `product_id`, `seller_id`, `order_id` là `VARCHAR`; ZIP prefix cũng là `VARCHAR` để giữ số `0` đầu.
4. Tọa độ latitude/longitude có thể âm; không dùng `ABS()` khi lưu hoặc hiển thị bản đồ.
5. `review_score` là review cấp đơn hàng. Khi phân tích rating theo product, cần ghi rõ đây là attribution từ review của order sang các item trong order.
