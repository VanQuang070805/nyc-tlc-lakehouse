# NYC TLC Lakehouse

[![CI](https://github.com/VanQuang070805/nyc-tlc-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/VanQuang070805/nyc-tlc-lakehouse/actions/workflows/ci.yml)

Đây là dự án cá nhân xây dựng một **data lakehouse end to end** cho dữ liệu NYC TLC Yellow Taxi trong một năm. Mục tiêu của dự án là thể hiện đầy đủ cách dữ liệu đi từ file nguồn, qua ingestion, lưu trữ Bronze, xử lý thành bảng Iceberg Silver, phục vụ bằng ClickHouse, mô hình hóa Gold bằng dbt và cuối cùng được tiêu thụ trong Power BI.

README này được viết để người đọc có thể hiểu cả **kiến trúc**, **lý do lựa chọn công nghệ**, **vai trò của từng component**, **mô hình dữ liệu**, **các cổng kiểm soát chất lượng** và **giới hạn hiện tại của bản local**.

## 1. Pipeline tổng thể

![NYC TLC Lakehouse pipeline](docs/nyc-tlc-lakehouse-pipeline.svg)

Sơ đồ nguồn Mermaid có thể chỉnh sửa nằm tại [`docs/nyc-tlc-lakehouse-pipeline.mmd`](docs/nyc-tlc-lakehouse-pipeline.mmd).

### Luồng dữ liệu

```text
NYC TLC Parquet + taxi_zone.csv
        -> Airbyte ingestion
        -> MinIO Bronze / raw objects
        -> PyArrow + PyIceberg validation and transformation
        -> Apache Iceberg Silver tables
        -> ClickHouse analytical serving
        -> dbt Core Gold models
        -> Power BI semantic model and dashboards
```

Luồng dữ liệu chính dùng mũi tên liền. Các bước kiểm tra chất lượng, manifest, lineage, monitoring và reconciliation là **control flow**; chúng quyết định dữ liệu có được phép đi tiếp lên Gold và Power BI hay không.

## 2. Bối cảnh bài toán

### Dataset

Phạm vi hiện tại gồm:

- 12 file Yellow Taxi Trip Records dạng Parquet, mỗi file tương ứng một tháng.
- 1 file `taxi_zone.csv` làm bảng tham chiếu zone.
- Mỗi file tháng phải xác định được `YYYY-MM` từ tên file.
- Dữ liệu gốc được tải từ trang [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).

Theo tài liệu TLC, trip records có các nhóm thông tin như thời gian đón/trả khách, zone đón/trả, quãng đường, số hành khách, fare, payment và rate type. TLC cũng công bố data dictionary và lookup table để giải thích các cột và taxi zone.

### Câu hỏi phân tích có thể trả lời

Dự án có thể tạo các chỉ số như:

- số chuyến theo ngày, tháng, giờ và khu vực;
- doanh thu và tổng tiền theo thời gian;
- quãng đường trung bình và fare trung bình;
- zone đón/trả có lưu lượng cao;
- so sánh weekday với weekend;
- xu hướng theo mùa hoặc theo tháng;
- tỷ lệ bản ghi lỗi, thiếu dữ liệu và duplicate.

### Vì sao chọn một năm dữ liệu

Một tháng đủ để thử pipeline, nhưng một năm giúp kiểm tra được tính đầy đủ theo 12 tháng, sự thay đổi theo mùa, khả năng partition theo thời gian, reconciliation giữa các layer và cách Power BI xử lý dữ liệu phân tích dài hơn.

## 3. Kiến trúc và vai trò từng công nghệ

### 3.1 NYC TLC Parquet và CSV: data sources

**Vai trò:** cung cấp dữ liệu đầu vào của pipeline.

Parquet là định dạng columnar phù hợp cho dữ liệu phân tích vì dữ liệu được tổ chức theo cột, có schema và hỗ trợ nén tốt. File CSV zone lookup được dùng để giải mã `LocationID` thành borough, zone và service zone.

Nguồn chưa được coi là dữ liệu sạch. Pipeline phải giữ nguyên bản gốc để có thể audit, đối chiếu với nguồn và chạy lại nếu logic Silver hoặc Gold thay đổi.

### 3.2 Airbyte: ingestion và replication

**Vai trò:** đưa dữ liệu từ source vào đích Bronze, quản lý trạng thái job và hỗ trợ retry.

Airbyte được dùng ở đây như một ingestion/replication tool, không phải nơi xây dựng business logic. Trong phạm vi local, dự án tạo 13 connection:

- 12 connection cho 12 file Parquet tháng;
- 1 connection cho `taxi_zone.csv`.

Mỗi lần chạy cần lưu connection ID, job ID, trạng thái, thời gian chạy, source file, số bản ghi và prefix đích. Việc tách mỗi file thành một connection giúp biết chính xác tháng nào lỗi, retry đúng tháng đó và không phải chạy lại toàn bộ năm.

Airbyte không chịu trách nhiệm quyết định một chuyến taxi hợp lệ hay không. Nó chỉ đảm bảo dữ liệu được copy có kiểm soát vào Bronze; các bước ép kiểu, deduplicate và business rule nằm ở Silver/Gold.

**Lý do sử dụng:** giảm code ingestion tự viết, dễ quan sát trạng thái đồng bộ, có cơ chế connection/job và phù hợp để minh họa ingestion trong một data platform.

### 3.3 MinIO: object storage và nền tảng Data Lake

**Vai trò:** lưu trữ file dạng object trên local bằng S3-compatible API.

MinIO là nơi lưu trữ vật lý của Data Lake trong dự án này. Nó không phải database quan hệ và không tự biến file thành bảng có schema, transaction hay lineage. Vì vậy MinIO được kết hợp với Apache Iceberg để quản lý table format.

Các vùng logic:

- `Bronze`: copy nguyên bản từ Airbyte, giữ định dạng và thông tin nguồn.
- `Silver`: data files và metadata của Iceberg sau khi đã chuẩn hóa.
- `quarantine`: bản ghi hoặc batch không đạt kiểm tra để điều tra.
- `metadata`: manifest, run log, checksum và thông tin kỹ thuật.

Ví dụ prefix:

```text
s3://lakehouse/bronze/nyc_tlc/yellow/source_month=YYYY-MM/
s3://lakehouse/bronze/nyc_tlc/taxi_zone/
s3://lakehouse/iceberg/silver/yellow_trips/
s3://lakehouse/quarantine/nyc_tlc/
```

**Lý do sử dụng:** mô phỏng object storage của cloud như Amazon S3 nhưng chạy local; chi phí thấp; phân tách storage khỏi compute; phù hợp để minh họa bản chất của Data Lakehouse.

### 3.4 Apache Iceberg: table format cho Silver

**Vai trò:** biến một tập data files trên object storage thành một bảng phân tích có metadata, snapshot, schema và partition spec.

Cần phân biệt:

- MinIO là **nơi lưu file**.
- Parquet là **định dạng file**.
- Iceberg là **table format và metadata layer**.
- PyArrow/PyIceberg hoặc engine khác là **compute và table writer**.

Khi ghi vào Iceberg, hệ thống không chỉ tạo Parquet files. Nó còn cập nhật table metadata và snapshot để reader biết schema hiện tại, file nào thuộc về snapshot nào, partition nào tồn tại và phiên bản nào là current.

Các tính năng quan trọng đối với dự án:

- schema evolution: thêm, đổi tên hoặc mở rộng kiểu cột có kiểm soát;
- hidden partitioning và partition evolution: consumer không phải phụ thuộc vào đường dẫn vật lý;
- snapshot và time travel: xem lại trạng thái bảng tại một thời điểm;
- optimistic concurrency và atomic metadata commit;
- metadata pruning để giảm số file cần đọc.

Partition Silver dự kiến theo `source_month` và/hoặc ngày pickup. Cách này phù hợp vì các truy vấn phân tích thường lọc theo thời gian. Partition không thay thế cho DQ; partition chỉ giúp tổ chức và đọc dữ liệu hiệu quả hơn.

**Lý do sử dụng:** giữ được ưu điểm linh hoạt của Data Lake nhưng bổ sung khả năng quản lý bảng, schema, snapshot và tính nhất quán mà raw file thuần túy không có.

### 3.5 PyArrow và PyIceberg: xử lý local

**Vai trò:** đọc Parquet, chuẩn hóa schema, xử lý record-level transformation và ghi/đọc Iceberg trong môi trường cá nhân.

Silver thực hiện các công việc:

1. đọc data files từ Bronze;
2. ánh xạ tên cột nguồn về tên chuẩn của dự án;
3. ép kiểu timestamp, integer, decimal và string;
4. loại hoặc đưa bản ghi lỗi vào quarantine;
5. thêm `source_month`, `source_file`, `pipeline_run_id`, `ingestion_ts`, `source_checksum`;
6. kiểm tra duplicate và khóa tham chiếu zone;
7. ghi bảng Iceberg theo schema và partition spec đã định nghĩa.

PyArrow/PyIceberg được chọn vì dataset một năm phù hợp với máy cá nhân và không cần khởi động cluster Spark ngay từ đầu. Khi kích thước dữ liệu hoặc logic tăng lên, có thể thay compute layer bằng Spark mà vẫn giữ Iceberg làm table format.

**Điểm cần nhớ:** PyArrow/PyIceberg là processing/table API trong dự án, không phải một hệ thống orchestration và cũng không phải database serving.

### 3.6 ClickHouse: analytical serving layer

**Vai trò:** cung cấp SQL endpoint nhanh cho truy vấn phân tích và làm nguồn kết nối cho dbt/Power BI.

ClickHouse là column-oriented analytical database. Nó phù hợp với các truy vấn quét nhiều dòng, chọn một số cột, aggregate theo thời gian, zone và các chiều phân tích. Trong kiến trúc này ClickHouse không thay thế MinIO:

- MinIO giữ Bronze và Iceberg data files;
- Iceberg quản lý bảng Silver trên object storage;
- ClickHouse phục vụ dữ liệu đã được chọn/đăng ký cho truy vấn BI.

ClickHouse là lớp serving để Power BI không phải đọc trực tiếp hàng nghìn file raw. Gold có thể được materialize thành table trong ClickHouse để giảm thời gian truy vấn và tạo một contract ổn định cho BI.

**Lý do sử dụng:** mã nguồn mở, chạy local bằng Docker, SQL dễ tiếp cận, phù hợp workload aggregation và nhẹ hơn việc triển khai một cụm warehouse cloud cho dự án cá nhân.

### 3.7 dbt Core: ELT transformation, test và documentation

**Vai trò:** quản lý các SQL model từ Silver/serving layer đến Gold, tạo dependency graph, test và documentation.

Trong project này dbt chạy sau khi Silver và ClickHouse đã sẵn sàng:

- staging model chuẩn hóa interface đọc từ Silver/serving;
- mart model tạo fact và dimension cho phân tích;
- tests kiểm tra not-null, unique, relationship và business rule;
- documentation mô tả model và column;
- lineage thể hiện model nào phụ thuộc vào model nào.

dbt dùng mô hình **ELT**: dữ liệu đã được load vào storage/serving trước, sau đó SQL transformation chạy bên trong hoặc thông qua analytical database. dbt không phải Apache Spark:

- dbt chủ yếu là framework quản lý SQL transformation, test và documentation;
- Spark là distributed compute engine cho dữ liệu lớn và xử lý phức tạp;
- trong project local, dbt + ClickHouse đủ cho Gold aggregation;
- Spark chỉ cần thêm khi workload vượt khả năng máy cá nhân hoặc cần distributed processing.

**Lý do sử dụng:** SQL dễ review, transformation có version control, test gắn với model và lineage rõ ràng cho nhà tuyển dụng/đồng đội.

### 3.8 Power BI: semantic model và consumption

**Vai trò:** xây semantic model, measures, relationships và dashboard cho người dùng cuối.

Power BI không phải nơi lưu raw data của lakehouse. Nó là consumption layer. Power BI đọc các bảng Gold đã được kiểm tra từ ClickHouse và xây mô hình logic thân thiện với người phân tích.

Semantic model của dự án gồm:

- fact table: `fct_daily_trips`;
- dimension date: `dim_date`;
- dimension zone: `dim_zone`;
- relationships từ dimension đến fact;
- measures như `Trip Count`, `Total Amount`, `Average Fare`, `Average Distance`;
- format, hidden technical columns và tên business-friendly;
- tùy chọn Import hoặc DirectQuery được ghi rõ trong tài liệu triển khai.

Power BI semantic model là lớp ý nghĩa nghiệp vụ nằm trên physical tables. Star schema là một lựa chọn cấu trúc dữ liệu tốt cho semantic model, nhưng hai khái niệm không đồng nhất:

- Star schema nói về cách tổ chức fact và dimension.
- Semantic model bao gồm table, relationship, measure, hierarchy, format, security và thuật ngữ nghiệp vụ.

### 3.9 Docker Compose: môi trường local

**Vai trò:** đóng gói và chạy các service local có cùng cấu hình.

Docker Compose hiện quản lý MinIO và ClickHouse trong [`docker-compose.yml`](docker-compose.yml). Volume được map ra ổ D để dữ liệu không mất khi container bị recreate.

Docker không phải một layer dữ liệu và không xử lý business transformation. Nó là runtime boundary giúp:

- cài service nhất quán;
- cô lập dependency;
- quản lý port, volume và lifecycle;
- giúp người khác clone repo và khởi động stack bằng một lệnh.

Airbyte có thể chạy bằng local installation/abctl tùy môi trường; README không giả định rằng Airbyte nằm trong cùng Compose file với MinIO và ClickHouse.

### 3.10 PowerShell orchestration

**Vai trò:** entry point đơn giản cho phase đầu của dự án cá nhân.

`scripts/check_environment.ps1` kiểm tra Docker, port, dung lượng ổ đĩa và điều kiện chạy. `scripts/inventory_sources.ps1` kiểm tra đúng 12 Parquet và một lookup CSV. `scripts/run_pipeline.ps1` mô tả thứ tự chạy và dừng có chủ đích trước các bước environment-specific.

Chọn PowerShell trước Airflow để giảm memory footprint và giảm số service phải chạy trên máy cá nhân. Airflow có thể được thêm sau khi cần DAG dependency, lịch chạy, retry policy, backfill và monitoring tập trung.

## 4. Mô hình Bronze - Silver - Gold

| Layer | Dữ liệu | Công việc chính | Người dùng | Điều kiện đi tiếp |
| --- | --- | --- | --- | --- |
| Bronze | Copy gần nguyên bản từ source | lưu giữ, audit, checksum, replay | data engineer | ingestion job thành công |
| Silver | Bảng Iceberg đã chuẩn hóa | ép kiểu, deduplicate, validate, quarantine, join lookup | data engineer, analyst | schema và DQ pass |
| Gold | Fact/dimension và aggregate | business logic, metric, grain, BI contract | analyst, Power BI | DQ + reconciliation pass |

### Bronze: bảo toàn khả năng truy vết

Bronze không cố gắng biến mọi thứ thành dữ liệu đẹp. Nó giữ source file, source month, ingestion timestamp, checksum và job metadata. Nếu Gold sai, có thể quay lại Bronze để so sánh với source mà không phải tải lại từ website.

### Silver: dữ liệu dùng chung đã đáng tin cậy

Silver là nơi xử lý kỹ thuật dùng chung. Ví dụ một file nguồn có tên cột khác theo năm hoặc kiểu timestamp không thống nhất; Silver chuẩn hóa thành schema canonical của dự án. Silver vẫn giữ các cột kỹ thuật để truy ngược về file nguồn.

Bản ghi không hợp lệ không nên bị xóa im lặng. Bản ghi phải được gắn reason code hoặc đưa vào quarantine để biết bị loại vì timestamp, amount, distance, zone hay schema.

### Gold: dữ liệu phục vụ câu hỏi kinh doanh

Gold không chỉ là dữ liệu đã sạch hơn. Gold phải có business grain và metric rõ ràng. Ví dụ:

- grain của `fct_daily_trips`: một dòng cho một `trip_date`, `source_month`, `pu_location_id`;
- `trip_count`: số chuyến trong grain đó;
- `total_distance`: tổng quãng đường;
- `total_fare_amount`: tổng fare;
- `total_amount`: tổng tiền;
- dimension zone cung cấp tên khu vực để người dùng không phải nhớ ID.

## 5. Mô hình dữ liệu

### 5.1 Grain là quyết định quan trọng nhất

Trước khi tạo fact table phải trả lời: **một dòng đại diện cho điều gì?** Nếu không định nghĩa grain, cùng một metric có thể bị đếm trùng khi join nhiều bảng.

Trong project, raw trip data có grain gần với một chuyến đi. Gold `fct_daily_trips` được aggregate thành một dòng theo ngày, tháng nguồn và zone đón. Đây là lựa chọn phù hợp cho dashboard tổng quan và giảm số dòng Power BI phải xử lý.

Nếu cần phân tích từng chuyến, có thể thêm `fct_trips` ở Gold với grain một chuyến; không nên giả vờ rằng bảng daily aggregate vẫn chứa đầy đủ chi tiết của trip-level.

### 5.2 Star schema

Star schema gồm một fact table ở trung tâm và các dimension bao quanh.

```text
dim_date  --------\
                   -> fct_daily_trips <- dim_zone
dim_payment ------/
```

Fact chứa số liệu và foreign key; dimension chứa ngữ cảnh để filter, group và drill-down. Với dự án này:

- `fct_daily_trips`: measures và các khóa phân tích;
- `dim_date`: ngày, tháng, quý, năm, weekday/weekend;
- `dim_zone`: location ID, zone, borough, service zone;
- có thể thêm `dim_payment` hoặc `dim_rate` nếu câu hỏi phân tích cần.

Ưu điểm:

- dễ hiểu với analyst;
- ít join hơn snowflake;
- phù hợp với Power BI relationships và DAX;
- metric có một nơi sở hữu rõ ràng;
- hiệu quả cho slice-and-dice và dashboard.

### 5.3 Fact và semantic measure không bị trùng ý nghĩa

Cột `total_amount` trong fact là dữ liệu vật lý được lưu theo grain. Measure `Total Amount = SUM(fct_daily_trips[total_amount])` trong Power BI là quy tắc tính toán trên các dòng phù hợp với filter context.

Nói cách khác:

- fact column trả lời: giá trị amount được lưu là bao nhiêu ở từng dòng;
- measure trả lời: cần tổng hợp amount như thế nào khi người dùng chọn ngày, zone hoặc tháng.

Không nên tạo một measure có business rule khác nhưng cùng tên với metric ở dbt nếu chưa thống nhất ownership. Quy tắc quan trọng cần được kiểm thử ở Gold hoặc semantic model, không rải rác trong nhiều lớp.

### 5.4 Data Lakehouse khác Data Warehouse trong project

- MinIO + Iceberg là phần lakehouse: lưu file linh hoạt và quản lý bảng phân tích trên object storage.
- ClickHouse là serving/warehouse-like layer: cung cấp SQL và tốc độ truy vấn cho Gold/BI.
- dbt là transformation layer: xây Gold, không phải storage.
- Power BI semantic model là lớp business consumption.

Không bắt buộc một hệ thống phải có đủ Data Lake, Lakehouse và Data Warehouse như ba sản phẩm tách biệt. Ở đây các vai trò được ghép thành một kiến trúc nhẹ để minh họa rõ bản chất từng component.

## 6. Data quality và các cổng kiểm soát

### Kiểm tra tại các thời điểm

| Thời điểm | Mục tiêu | Ví dụ |
| --- | --- | --- |
| Source/ingestion | biết dữ liệu có đủ không | đủ 12 tháng, file tồn tại, checksum |
| Bronze | biết bản sao có toàn vẹn không | số file, kích thước, số record, job status |
| Silver | biết dữ liệu có dùng được không | schema, type, null, duplicate, range, zone key |
| Gold | biết metric có đúng không | grain, relationship, aggregate, reconciliation |
| Power BI | biết người dùng thấy đúng không | refresh status, measure validation, filter behavior |

### Các nhóm rule

- Completeness: đủ 12 tháng và đủ file lookup.
- Schema validity: cột bắt buộc tồn tại, kiểu dữ liệu đúng hoặc có mapping version.
- Validity: pickup không sau dropoff; distance, passenger và amount không âm theo rule đã thống nhất.
- Uniqueness: phát hiện bản ghi duplicate khi retry ingestion hoặc lặp file.
- Referential integrity: `PULocationID` và `DOLocationID` khớp `dim_zone` khi dữ liệu nguồn yêu cầu.
- Consistency: tổng record, trip count và amount giữa các layer phải khớp theo transformation rule.
- Freshness: tháng mới nhất đã được ingest và Gold cập nhật.

### Release gate

Gold và Power BI chỉ được refresh khi:

1. 13 ingestion jobs đã thành công;
2. schema validation pass;
3. quarantine rate nằm trong ngưỡng được chấp nhận;
4. monthly/annual reconciliation pass;
5. `dbt build` và `dbt test` pass.

## 7. Governance, metadata và lineage

Governance trong một project cá nhân không cần bắt đầu bằng một catalog enterprise lớn. Repo này thể hiện các nguyên tắc cốt lõi bằng artefact có thể review:

- source manifest: file nào phải có, thuộc tháng nào, trạng thái gì;
- data contract: schema, business meaning, required/optional column và DQ rule;
- technical metadata: run ID, ingestion time, source file, checksum;
- lineage: source -> Airbyte -> Bronze -> Silver -> ClickHouse -> dbt Gold -> Power BI;
- ownership: Airbyte chịu ingestion, Silver chịu technical quality, dbt chịu SQL Gold, Power BI chịu semantic measures;
- security: credentials nằm trong `.env`, `.env` không commit, dữ liệu thật không commit;
- retention: Bronze giữ để replay, quarantine giữ để điều tra, Gold chỉ giữ bản được publish.

## 8. Monitoring và vận hành

Monitoring không chỉ là xem container còn chạy hay không. Cần theo dõi cả:

- Airbyte connection/job status;
- số tháng đã ingest;
- số bản ghi theo tháng và theo layer;
- thời gian chạy và freshness;
- số bản ghi quarantine và nguyên nhân;
- DQ failure và reconciliation variance;
- ClickHouse health và query errors;
- dbt model/test status;
- Power BI refresh status.

Log cần có `pipeline_run_id` để ghép các sự kiện trong một lần chạy. Khi một dashboard sai, người vận hành phải đi ngược được từ Gold về Silver, Bronze và source file.

## 9. Vì sao chọn stack này

| Công nghệ | Lý do chọn trong project cá nhân | Không dùng để làm gì |
| --- | --- | --- |
| Airbyte | giảm code ingestion, job status, retry | không chứa business transformation |
| MinIO | mô phỏng S3/local object storage, giữ Bronze | không phải relational database |
| Apache Iceberg | table format, metadata, snapshot, schema evolution | không phải compute engine |
| PyArrow/PyIceberg | xử lý local và ghi Iceberg, phù hợp máy cá nhân | không thay thế distributed Spark ở quy mô lớn |
| ClickHouse | SQL serving nhanh cho aggregation và BI | không phải raw immutable lake storage |
| dbt Core | SQL models, tests, docs, lineage cho Gold | không phải ingestion tool hoặc Spark cluster |
| Power BI | semantic model, DAX, report và dashboard | không phải nơi kiểm soát raw pipeline |
| Docker Compose | reproducible local runtime cho services | không phải data transformation layer |
| PowerShell | orchestration phase đầu, ít tài nguyên | chưa phải scheduler enterprise |

### Các lựa chọn chưa thêm vào phase đầu

- **Spark/PySpark:** chưa cần cho một project local một năm; thêm khi dữ liệu hoặc transformation vượt khả năng single-node.
- **Airflow:** chưa cần khi pipeline còn chạy một lần/tuần và muốn tiết kiệm memory; thêm khi cần DAG, scheduling, retry, backfill và alert tập trung.
- **dbt Cloud:** không cần vì project dùng dbt Core local và muốn kiểm soát chi phí.
- **PostgreSQL:** có thể dùng cho metadata hoặc fallback SQL, nhưng không phải analytical serving chính trong stack hiện tại.

Các lựa chọn này không có nghĩa công nghệ bị loại là kém; chúng chỉ chưa tối ưu cho mục tiêu học tập, máy cá nhân và giới hạn dung lượng hiện tại.

## 10. Cách chạy local

```powershell
Copy-Item .env.example .env
docker compose --env-file .env config --quiet
docker compose --env-file .env up -d
powershell -ExecutionPolicy Bypass -File .\scripts\check_environment.ps1
powershell -ExecutionPolicy Bypass -File .\scripts\inventory_sources.ps1
```

Sau đó cấu hình và chạy 13 Airbyte connections theo [`ingestion/airbyte/README.md`](ingestion/airbyte/README.md), xây Silver, chạy DQ, rồi chạy dbt trong thư mục `dbt_nyc`.

Không chạy pipeline 12 tháng nếu ổ đĩa còn quá ít dung lượng. Bronze, Iceberg metadata, ClickHouse data và log đều tạo thêm dữ liệu ngoài kích thước file Parquet ban đầu.

## 11. Trạng thái hiện tại và phạm vi trung thực

Repository hiện đã có **scaffold, cấu hình, tài liệu, dbt starter models, test contract và Docker Compose**. `scripts/run_pipeline.ps1` là skeleton có kiểm soát và cố ý dừng trước các bước phụ thuộc vào connection ID Airbyte và implementation Silver cụ thể.

Các việc tiếp theo để trở thành pipeline chạy tự động hoàn chỉnh:

1. cấu hình Airbyte source/destination thật và lưu connection IDs ngoài Git;
2. triển khai `src/silver/build_silver.py` đọc Bronze và ghi Iceberg;
3. triển khai DQ/reconciliation executable;
4. đăng ký Silver table trong ClickHouse hoặc tạo serving views;
5. chạy `dbt build` trên ClickHouse và kiểm tra Gold;
6. tạo Power BI semantic model, measures và refresh procedure;
7. chỉ sau đó mới đưa orchestration vào lịch chạy tự động.

Việc mô tả rõ trạng thái này giúp README phản ánh đúng năng lực của hệ thống thay vì tuyên bố pipeline đã production-ready khi các connection và Silver job còn cần cấu hình.

## 12. Cấu trúc repository

- `config/`: manifest và cấu hình mẫu.
- `data/`: mount points local cho landing, Bronze, Silver, Gold, quarantine và metadata; dữ liệu thật bị Git ignore.
- `ingestion/airbyte/`: hướng dẫn ingestion.
- `src/`: các boundary cho Silver, quality, governance, monitoring và orchestration.
- `dbt_nyc/`: dbt project, staging model, Gold mart và tests.
- `scripts/`: preflight, source inventory và run entry point.
- `docs/`: kiến trúc, data contract, runbook và sơ đồ pipeline.
- `powerbi/`: hướng dẫn kết nối Power BI.
- `tests/`: kiểm tra contract của repository.

## 13. Tài liệu tham khảo

- [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
- [Apache Iceberg documentation](https://iceberg.apache.org/docs/latest/)
- [Apache Iceberg table evolution](https://iceberg.apache.org/docs/latest/evolution/)
- [MinIO documentation](https://min.io/docs/minio/linux/index.html)
- [Airbyte documentation](https://docs.airbyte.com/)
- [ClickHouse documentation](https://clickhouse.com/docs)
- [dbt Developer Hub](https://docs.getdbt.com/)
- [Power BI semantic models](https://learn.microsoft.com/en-us/power-bi/connect-data/service-datasets-understand)
- [Docker Compose documentation](https://docs.docker.com/compose/)

## 14. Tóm tắt để trình bày với nhà tuyển dụng

> Tôi xây dựng một lakehouse local cho 12 tháng NYC TLC Yellow Taxi. Airbyte chịu trách nhiệm ingestion vào MinIO Bronze; PyArrow/PyIceberg chuẩn hóa và ghi Iceberg Silver; ClickHouse cung cấp analytical serving; dbt Core xây Gold bằng SQL kèm test và documentation; Power BI xây semantic model và dashboard. Tôi kiểm soát completeness, schema, validity, uniqueness, referential integrity và reconciliation trước khi publish Gold. Docker Compose giúp tái lập môi trường local, còn manifest, checksum, run ID và lineage giúp truy vết dữ liệu từ dashboard về file nguồn.
