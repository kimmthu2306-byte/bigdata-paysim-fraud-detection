from pyspark.sql.functions import abs, col
from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer, VectorAssembler

from config.spark_config import get_spark_session, HDFS_PATHS


def main():

    # ==========================================
    # 1. KHỞI TẠO SPARK
    # ==========================================
    spark = get_spark_session(
        app_name="PaySim_Feature_Engineering"
    )

    print("=" * 70)
    print("FEATURE ENGINEERING PIPELINE")
    print("=" * 70)

    # ==========================================
    # 2. ĐỌC DỮ LIỆU ĐÃ CÂN BẰNG
    # ==========================================
    input_path = (
        HDFS_PATHS["curated"]
        + "/balanced_paysim"
    )

    df = spark.read.parquet(input_path)

    print(f"\nĐọc dữ liệu từ: {input_path}")
    print(f"Số dòng: {df.count():,}")

    # ==========================================
    # 3. TẠO ĐẶC TRƯNG MỚI
    # ==========================================

    # Chênh lệch số dư tài khoản nguồn
    df = df.withColumn(
        "balanceOrigDiff",
        abs(
            col("oldbalanceOrg")
            - col("newbalanceOrig")
        )
    )

    # Chênh lệch số dư tài khoản đích
    df = df.withColumn(
        "balanceDestDiff",
        abs(
            col("newbalanceDest")
            - col("oldbalanceDest")
        )
    )

    # Chênh lệch giữa số tiền giao dịch
    # và thay đổi số dư tài khoản nguồn
    df = df.withColumn(
        "amountOrigDiff",
        abs(
            col("amount")
            - col("balanceOrigDiff")
        )
    )

    # ==========================================
    # 4. STRING INDEXER
    # ==========================================

    type_indexer = StringIndexer(
        inputCol="type",
        outputCol="type_index",
        handleInvalid="keep"
    )

    # ==========================================
    # 5. VECTOR ASSEMBLER
    # ==========================================

    feature_columns = [
        "step",
        "amount",
        "oldbalanceOrg",
        "newbalanceOrig",
        "oldbalanceDest",
        "newbalanceDest",
        "isFlaggedFraud",
        "balanceOrigDiff",
        "balanceDestDiff",
        "amountOrigDiff",
        "type_index"
    ]

    assembler = VectorAssembler(
        inputCols=feature_columns,
        outputCol="features",
        handleInvalid="keep"
    )

    # ==========================================
    # 6. TẠO PIPELINE
    # ==========================================

    pipeline = Pipeline(
        stages=[
            type_indexer,
            assembler
        ]
    )

    # ==========================================
    # 7. FIT VÀ TRANSFORM
    # ==========================================

    print("\nĐang chạy Pipeline...")

    pipeline_model = pipeline.fit(df)

    transformed_df = pipeline_model.transform(df)

    # ==========================================
    # 8. KIỂM TRA KẾT QUẢ
    # ==========================================

    print("\nSchema sau Feature Engineering:")

    transformed_df.select(
        "isFraud",
        "type",
        "type_index",
        "features"
    ).printSchema()

    print("\nMột số dòng dữ liệu sau biến đổi:")

    transformed_df.select(
        "isFraud",
        "type",
        "type_index",
        "features"
    ).show(10, truncate=False)

    # ==========================================
    # 9. LƯU DỮ LIỆU FEATURE
    # ==========================================

    output_path = (
        HDFS_PATHS["curated"]
        + "/paysim_features"
    )

    transformed_df.write \
        .mode("overwrite") \
        .parquet(output_path)

    print("\n" + "=" * 70)
    print("HOÀN THÀNH FEATURE ENGINEERING")
    print(f"Dữ liệu đã lưu tại: {output_path}")
    print("=" * 70)

    spark.stop()


if __name__ == "__main__":
    main()