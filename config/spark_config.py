"""
spark_config.py
================
Module dung chung cho ca nhom de khoi tao SparkSession dong nhat.

Muc dich:
- Tranh moi thanh vien tu viet SparkSession rieng (khac config -> ket qua
  khong nhat quan, kho debug).
- Tap trung cac duong dan HDFS (raw / processed / curated zone) vao 1 noi
  duy nhat, dung theo kien truc Data Lake: raw -> processed -> curated.
- De dang doi cau hinh (vi du: doi memory, doi HDFS host) ma khong phai
  sua code o nhieu file.

Cach dung trong cac script khac cua nhom:
------------------------------------------
    from config.spark_config import get_spark_session, HDFS_PATHS

    spark = get_spark_session(app_name="Fraud_Detection_EDA")
    df = spark.read.parquet(HDFS_PATHS["processed"])
    ...
    spark.stop()
"""

from pyspark.sql import SparkSession


# ---------------------------------------------------------------------------
# 1. CAU HINH HDFS - Data Lake Zones
# ---------------------------------------------------------------------------
# Doi HDFS_HOST neu chay tren may khac hoac cluster that (vi du namenode
# chay tren port khac, hoac dung HA voi nameservice).
HDFS_HOST = "hdfs://localhost:9000"

HDFS_PATHS = {
    # Raw Zone: du lieu tho, khong chinh sua, giu nguyen dinh dang goc (CSV)
    "raw": f"{HDFS_HOST}/data_lake/raw/paysim/PS_20174392719_1491204439457_log.csv",

    # Processed Zone: du lieu da lam sach, chuan hoa kieu du lieu, luu Parquet
    "processed": f"{HDFS_HOST}/data_lake/processed/paysim_parquet",

    # Curated Zone: du lieu da tong hop / feature engineering, san sang cho
    # bao cao hoac model ML. Cac ban them subfolder khi can, vi du:
    # HDFS_HOST + "/data_lake/curated/fraud_by_type"
    "curated": f"{HDFS_HOST}/data_lake/curated",
}


# ---------------------------------------------------------------------------
# 2. CAU HINH SPARK MAC DINH
# ---------------------------------------------------------------------------
# Cac gia tri nay ap dung cho moi nguoi trong nhom khi chay local.
# Neu may ai yeu hon, co the override qua tham so cua get_spark_session().
DEFAULT_SPARK_CONFIG = {
    "spark.driver.memory": "4g",
    "spark.executor.memory": "4g",
    "spark.sql.shuffle.partitions": "12",       # phu hop may local ~4-8 core
    "spark.sql.parquet.compression.codec": "snappy",
    "spark.serializer": "org.apache.spark.serializer.KryoSerializer",
    "spark.sql.session.timeZone": "Asia/Ho_Chi_Minh",
}


def get_spark_session(app_name: str = "BigData_PaySim_Project",
                       master: str = "local[*]",
                       extra_config: dict | None = None) -> SparkSession:
    """
    Khoi tao (hoac lay lai neu da ton tai) mot SparkSession dong nhat.

    Tham so
    -------
    app_name : str
        Ten ung dung Spark, nen dat ten ro rang theo tung buoc xu ly,
        vi du: "PaySim_CSV_to_Parquet", "PaySim_EDA", "PaySim_Fraud_Model".
    master : str
        Che do chay Spark. Mac dinh "local[*]" (dung toan bo core may local).
        Neu chay tren cluster YARN, doi thanh "yarn".
    extra_config : dict, optional
        Cac cau hinh rieng muon ghi de len DEFAULT_SPARK_CONFIG,
        vi du: {"spark.driver.memory": "2g"} neu may yeu hon.

    Tra ve
    ------
    SparkSession da duoc cau hinh san.
    """
    builder = SparkSession.builder.appName(app_name).master(master)

    # Ap dung config mac dinh
    config = dict(DEFAULT_SPARK_CONFIG)

    # Ghi de neu co config rieng cua tung script
    if extra_config:
        config.update(extra_config)

    for key, value in config.items():
        builder = builder.config(key, value)

    spark = builder.getOrCreate()

    # Giam bot log INFO/WARN rac ra man hinh, chi giu WARN tro len
    spark.sparkContext.setLogLevel("WARN")

    return spark


def read_raw_csv(spark: SparkSession):
    """
    Ham tien ich: doc du lieu tho tu Raw Zone voi cac option chuan hoa
    dung chung cho ca nhom (tranh moi nguoi tu doc voi option khac nhau).
    """
    return (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(HDFS_PATHS["raw"])
    )


def read_processed_parquet(spark: SparkSession):
    """
    Ham tien ich: doc du lieu da xu ly (Parquet) tu Processed Zone.
    """
    return spark.read.parquet(HDFS_PATHS["processed"])


# ---------------------------------------------------------------------------
# 3. TEST NHANH
# ---------------------------------------------------------------------------
# Chay truc tiep file nay (python config/spark_config.py) de kiem tra
# ket noi HDFS va cau hinh Spark co hoat dong dung khong.
if __name__ == "__main__":
    spark = get_spark_session(app_name="Test_Spark_Config")

    print("Spark version:", spark.version)
    print("Master:", spark.sparkContext.master)
    print("HDFS paths dang dung:")
    for zone, path in HDFS_PATHS.items():
        print(f"  - {zone}: {path}")

    df = read_processed_parquet(spark)
    print("So dong doc tu Processed Zone (Parquet):", df.count())
    df.printSchema()

    spark.stop()
