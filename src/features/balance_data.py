from config.spark_config import (
    get_spark_session,
    read_processed_parquet,
    HDFS_PATHS
)


def main():
    # ==========================================
    # 1. KHỞI TẠO SPARK VÀ ĐỌC DỮ LIỆU
    # ==========================================
    spark = get_spark_session(app_name="PaySim_Downsampling")

    df = read_processed_parquet(spark)

    print("=" * 70)
    print("XỬ LÝ MẤT CÂN BẰNG DỮ LIỆU")
    print("=" * 70)

    # ==========================================
    # 2. TÁCH FRAUD VÀ NON-FRAUD
    # ==========================================
    fraud_df = df.filter(df.isFraud == 1)
    non_fraud_df = df.filter(df.isFraud == 0)

    fraud_count = fraud_df.count()
    non_fraud_count = non_fraud_df.count()

    print(f"\nFraud: {fraud_count:,}")
    print(f"Non-Fraud: {non_fraud_count:,}")

    # ==========================================
    # 3. DOWN-SAMPLING LỚP ĐA SỐ
    # ==========================================

    sampling_fraction = fraud_count / non_fraud_count

    balanced_non_fraud_df = non_fraud_df.sample(
        withReplacement=False,
        fraction=sampling_fraction,
        seed=42
    )

    # ==========================================
    # 4. GHÉP HAI LỚP
    # ==========================================
    balanced_df = fraud_df.unionByName(
        balanced_non_fraud_df
    )

    # Xáo trộn dữ liệu
    balanced_df = balanced_df.orderBy("step")

    # ==========================================
    # 5. KIỂM TRA KẾT QUẢ
    # ==========================================
    print("\n" + "=" * 70)
    print("PHÂN BỐ SAU KHI DOWN-SAMPLING")
    print("=" * 70)

    balanced_df.groupBy("isFraud") \
        .count() \
        .orderBy("isFraud") \
        .show()

    balanced_count = balanced_df.count()

    print(f"\nTổng số mẫu sau cân bằng: {balanced_count:,}")

    # ==========================================
    # 6. LƯU VÀO HDFS CURATED ZONE
    # ==========================================

    output_path = (
        HDFS_PATHS["curated"]
        + "/balanced_paysim"
    )

    print(f"\nĐang lưu dữ liệu vào:")
    print(output_path)

    balanced_df.write \
        .mode("overwrite") \
        .parquet(output_path)

    print("\nĐÃ HOÀN THÀNH DOWN-SAMPLING")

    spark.stop()


if __name__ == "__main__":
    main()