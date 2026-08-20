# Đồ án Big Data — Phát hiện gian lận giao dịch với PaySim

Đồ án xây dựng pipeline Big Data hoàn chỉnh trên Hadoop + Spark: từ nạp dữ liệu thô (Data Ingestion) vào Data Lake, tối ưu lưu trữ (Parquet), đến phân tích và (tùy chọn) xây dựng mô hình phát hiện gian lận trên bộ dữ liệu mô phỏng giao dịch di động **PaySim**.

## Mục lục

- [Kiến trúc tổng quan](#kiến-trúc-tổng-quan)
- [Cấu trúc thư mục](#cấu-trúc-thư-mục)
- [Yêu cầu môi trường](#yêu-cầu-môi-trường)
- [Hướng dẫn cài đặt](#hướng-dẫn-cài-đặt)
- [Quy trình sử dụng](#quy-trình-sử-dụng)
- [Dữ liệu](#dữ-liệu)
- [Thành viên nhóm](#thành-viên-nhóm)

---

## Kiến trúc tổng quan

Dữ liệu được tổ chức theo mô hình **Data Lake 3 vùng (Medallion Architecture)** trên HDFS:

```
┌─────────────┐      ┌──────────────────┐      ┌─────────────────┐
│   RAW ZONE  │  →   │  PROCESSED ZONE  │  →   │   CURATED ZONE   │
│  (CSV gốc)  │      │  (Parquet+Snappy)│      │ (Aggregated/ML)  │
└─────────────┘      └──────────────────┘      └─────────────────┘
```

| Vùng | Vị trí HDFS | Định dạng | Mục đích |
|---|---|---|---|
| **Raw** | `/data_lake/raw/paysim/` | CSV | Dữ liệu thô, giữ nguyên bản gốc, không chỉnh sửa |
| **Processed** | `/data_lake/processed/paysim_parquet/` | Parquet (Snappy, partition theo `type`) | Dữ liệu đã chuẩn hóa kiểu, tối ưu cho truy vấn |
| **Curated** | `/data_lake/curated/` | Parquet | Dữ liệu tổng hợp, feature engineering, phục vụ báo cáo/model |

**Công nghệ sử dụng:**
- **Hadoop 3.3.0** (HDFS) — lưu trữ phân tán, đóng vai trò Data Lake
- **Apache Spark 3.5.1** (PySpark) — xử lý dữ liệu phân tán
- **Parquet + Snappy** — định dạng lưu trữ tối ưu (giảm ~48% dung lượng so với CSV)

---

## Cấu trúc thư mục

```
bigdata_project/
├── config/
│   ├── __init__.py                 # đánh dấu config là Python package
│   └── spark_config.py             # khởi tạo SparkSession dùng chung cả nhóm
├── convert_to_parquet.py           # đọc CSV từ Raw Zone, ghi Parquet vào Processed Zone
├── analysis/                       # (thêm khi làm EDA / phân tích)
├── models/                         # (thêm khi làm Fraud Detection Model)
├── notebooks/                      # (thêm nếu dùng Jupyter Notebook)
├── setup_env.bat                   # thiết lập nhanh biến môi trường (JAVA_HOME, SPARK_HOME...)
├── requirements.txt                # danh sách thư viện Python
└── README.md                       # file này
```

---

## Yêu cầu môi trường

| Thành phần | Phiên bản khuyến nghị | Ghi chú |
|---|---|---|
| Windows | 10/11 | Đồ án phát triển và test trên Windows |
| Java (JDK) | 1.8.0 (JDK 8) | Bắt buộc cho Hadoop + Spark |
| Hadoop | 3.3.0 | HDFS single-node (pseudo-distributed) |
| Python | 3.10 hoặc 3.11 | **Không dùng 3.12+**, dễ lỗi thiếu `distutils` với PySpark 3.5.x |
| PySpark | 3.5.1 | Cài qua `pip`, xem `requirements.txt` |

---

## Hướng dẫn cài đặt

### 1. Cài Java, Hadoop (đã có sẵn nếu bạn theo đúng hướng dẫn ban đầu)

Kiểm tra:
```cmd
java -version
jps
```
`jps` phải thấy `NameNode`, `DataNode`, `ResourceManager`, `NodeManager` đang chạy.

### 2. Tạo virtual environment riêng cho Spark (dùng Python 3.10/3.11)

```cmd
C:\Python310\python.exe -m venv C:\spark_env
C:\spark_env\Scripts\activate
```

### 3. Cài các thư viện cần thiết

```cmd
pip install -r requirements.txt
```

### 4. Thiết lập biến môi trường (mỗi lần mở CMD mới)

Project đã có sẵn file `setup_env.bat` để tự động set toàn bộ biến môi trường cần thiết (`JAVA_HOME`, `HADOOP_HOME`, `SPARK_HOME`, `PYSPARK_PYTHON`...).

**Trước khi dùng lần đầu:** mở `setup_env.bat` bằng Notepad, sửa 3 dòng trong phần `CAU HINH` cho đúng với máy của bạn (mỗi thành viên có thể cài ở vị trí khác nhau):

```bat
set "JAVA_HOME=C:\jdk1.8.0_201"
set "HADOOP_HOME=C:\hadoop-3.3.0"
set "SPARK_VENV=C:\spark_env"
```

> Dùng lệnh `where java` để tìm đúng đường dẫn JDK trên máy bạn nếu khác với giá trị mặc định.

**Mỗi lần mở CMD mới để làm việc**, chỉ cần chạy:

```cmd
cd C:\bigdata_project
setup_env.bat
```

File sẽ tự kiểm tra và cảnh báo nếu đường dẫn nào không tồn tại (thiếu Java, thiếu venv, thiếu `winutils.exe`...), giúp phát hiện lỗi cấu hình sớm trước khi chạy Spark.

### 5. Kiểm tra cài đặt thành công

```cmd
setup_env.bat
pyspark --version
python config\spark_config.py
```

Nếu lệnh thứ 2 in ra được `Spark version`, danh sách `HDFS paths`, và số dòng đọc từ Processed Zone → môi trường đã sẵn sàng.

---

## Quy trình sử dụng

### Bước 1 — Khởi động HDFS

```cmd
cd C:\hadoop-3.3.0\sbin
start-dfs.cmd
jps
```

### Bước 2 — Nạp dữ liệu thô vào Raw Zone (Data Ingestion)

```cmd
hdfs dfs -mkdir -p /data_lake/raw/paysim
hdfs dfs -put "đường_dẫn_tới_file_PaySim.csv" /data_lake/raw/paysim/
```

### Bước 3 — Chuyển đổi sang Parquet (Tối ưu lưu trữ)

Đảm bảo đã chạy `setup_env.bat` trong phiên CMD hiện tại (xem [Hướng dẫn cài đặt](#hướng-dẫn-cài-đặt) bước 4), sau đó:

```cmd
cd C:\bigdata_project
spark-submit convert_to_parquet.py
```

Script sẽ đọc CSV từ Raw Zone, chuẩn hóa kiểu dữ liệu, ghi ra Parquet (nén Snappy, partition theo cột `type`) vào Processed Zone.

### Bước 4 — Dùng SparkSession dùng chung cho phân tích/model

Mọi script phân tích trong nhóm nên bắt đầu bằng:

```python
from config.spark_config import get_spark_session, read_processed_parquet

spark = get_spark_session(app_name="Ten_Buoc_Xu_Ly")
df = read_processed_parquet(spark)

# ... code xử lý ...

spark.stop()
```

### Bước 5 — Kiểm tra dữ liệu trên HDFS

```cmd
hdfs dfs -ls -R /data_lake/processed/paysim_parquet
hdfs dfs -du -s -h /data_lake/raw/paysim
hdfs dfs -du -s -h /data_lake/processed/paysim_parquet
```

---

## Dữ liệu

**PaySim** là bộ dữ liệu mô phỏng giao dịch tài chính di động, được sinh ra dựa trên dữ liệu giao dịch thật của một nhà cung cấp dịch vụ tiền di động, dùng để nghiên cứu phát hiện gian lận (fraud detection).

| Thuộc tính | Giá trị |
|---|---|
| Số dòng | 6,362,620 |
| Số cột | 11 |
| Kích thước CSV gốc | ~470.7 MB |
| Kích thước Parquet (Snappy) | ~246.6 MB (giảm ~48%) |

**Mô tả các cột:**

| Cột | Kiểu | Ý nghĩa |
|---|---|---|
| `step` | int | Đơn vị thời gian (1 step = 1 giờ, tổng 744 step ≈ 30 ngày) |
| `type` | string | Loại giao dịch: PAYMENT, TRANSFER, CASH_OUT, CASH_IN, DEBIT |
| `amount` | double | Số tiền giao dịch |
| `nameOrig` | string | Mã tài khoản nguồn |
| `oldbalanceOrg` | double | Số dư tài khoản nguồn trước giao dịch |
| `newbalanceOrig` | double | Số dư tài khoản nguồn sau giao dịch |
| `nameDest` | string | Mã tài khoản đích |
| `oldbalanceDest` | double | Số dư tài khoản đích trước giao dịch |
| `newbalanceDest` | double | Số dư tài khoản đích sau giao dịch |
| `isFraud` | int | Nhãn gian lận (1 = gian lận, 0 = bình thường) |
| `isFlaggedFraud` | int | Hệ thống tự động gắn cờ nghi ngờ gian lận (dựa trên luật đơn giản) |

---

## Thành viên nhóm

| Họ tên | Vai trò | Công việc phụ trách |
|---|---|---|
| _(điền tên)_ | | |
| _(điền tên)_ | | |
| _(điền tên)_ | | |

---

## Ghi chú

- Đồ án chạy trên môi trường **local single-node** (giả lập cluster trên 1 máy). Nếu triển khai thật trên cluster nhiều node, cần đổi `master` trong `spark_config.py` từ `local[*]` sang `yarn` và cập nhật `HDFS_HOST` theo địa chỉ NameNode thật.
- Toàn bộ cấu hình Spark (memory, số partition, codec nén...) được tập trung tại `config/spark_config.py` để đảm bảo tính nhất quán khi nhiều thành viên cùng chạy và so sánh kết quả.

---

---

##Thành viên 2 - Data Analysis & Feature Engineering

### 1. Exploratory Data Analysis (EDA)

EDA được thực hiện bằng **PySpark SQL** trên dữ liệu PaySim đã được lưu dưới định dạng Parquet.

**File thực hiện:**

`analysis/eda_paysim.py`

Các nội dung phân tích gồm:

- Tổng quan số lượng giao dịch và cấu trúc dữ liệu.
- Phân bố giao dịch theo từng loại giao dịch.
- Phân bố giữa giao dịch Fraud và Non-Fraud.
- Tỷ lệ gian lận theo từng loại giao dịch.
- So sánh số tiền giao dịch giữa Fraud và Non-Fraud.
- Phân bố giao dịch gian lận theo `step`.
- Phân tích mẫu giao dịch `TRANSFER → CASH_OUT`.
- So sánh giữa `isFraud` và `isFlaggedFraud`.

### 2. Data Imbalance Handling

Dữ liệu PaySim có sự mất cân bằng rất lớn:

| Class | Number of transactions |
|---|---:|
| Fraud | 8,213 |
| Non-Fraud | 6,354,407 |

Để xử lý mất cân bằng dữ liệu, sử dụng kỹ thuật **Down-sampling** bằng PySpark để giảm số lượng giao dịch thuộc lớp Non-Fraud.

**File thực hiện:**

`src/features/balance_data.py`

Sau khi Down-sampling:

| Class | Number of transactions |
|---|---:|
| Fraud | 8,213 |
| Non-Fraud | 8,261 |

Tổng số mẫu sau cân bằng: **16,474**.

Dữ liệu sau khi xử lý được lưu tại:

`hdfs://localhost:9000/data_lake/curated/balanced_paysim`

### 3. Feature Engineering Pipeline

Pipeline biến đổi đặc trưng được xây dựng bằng **PySpark ML**.

**File thực hiện:**

`src/features/feature_pipeline.py`

Pipeline gồm các bước:

1. Đọc dữ liệu đã được cân bằng từ Curated Zone.
2. Tạo các đặc trưng mới:
   - `balanceOrigDiff`
   - `balanceDestDiff`
   - `amountOrigDiff`
3. Sử dụng `StringIndexer` để chuyển đổi thuộc tính `type` thành `type_index`.
4. Sử dụng `VectorAssembler` để kết hợp các đặc trưng thành vector `features`.
5. Lưu dữ liệu sau Feature Engineering vào HDFS.

Vector `features` bao gồm:

```text
step
amount
oldbalanceOrg
newbalanceOrig
oldbalanceDest
newbalanceDest
isFlaggedFraud
balanceOrigDiff
balanceDestDiff
amountOrigDiff
type_index