from config.spark_config import get_spark_session, read_processed_parquet


def main():
    # ==========================================
    # 1. KHỞI TẠO SPARK VÀ ĐỌC DỮ LIỆU
    # ==========================================
    spark = get_spark_session(app_name="PaySim_EDA")
    df = read_processed_parquet(spark)

    # Tạo SQL View để sử dụng PySpark SQL
    df.createOrReplaceTempView("transactions")

    # ==========================================
    # 1. TỔNG QUAN DỮ LIỆU
    # ==========================================
    print("\n" + "=" * 70)
    print("1. TỔNG QUAN DỮ LIỆU")
    print("=" * 70)

    print(f"Tổng số giao dịch: {df.count():,}")
    print(f"Số cột: {len(df.columns)}")

    print("\nSchema:")
    df.printSchema()

    print("\n5 dòng dữ liệu đầu tiên:")
    df.show(5, truncate=False)

    # ==========================================
    # 2. PHÂN BỐ THEO LOẠI GIAO DỊCH
    # ==========================================
    print("\n" + "=" * 70)
    print("2. PHÂN BỐ GIAO DỊCH THEO TYPE")
    print("=" * 70)

    spark.sql("""
        SELECT
            type,
            COUNT(*) AS total_transactions,
            ROUND(
                COUNT(*) * 100.0 /
                (SELECT COUNT(*) FROM transactions),
                2
            ) AS percentage
        FROM transactions
        GROUP BY type
        ORDER BY total_transactions DESC
    """).show(truncate=False)

    # ==========================================
    # 3. PHÂN BỐ FRAUD / NON-FRAUD
    # ==========================================
    print("\n" + "=" * 70)
    print("3. PHÂN BỐ GIAN LẬN")
    print("=" * 70)

    spark.sql("""
        SELECT
            isFraud,
            COUNT(*) AS total_transactions,
            ROUND(
                COUNT(*) * 100.0 /
                (SELECT COUNT(*) FROM transactions),
                4
            ) AS percentage
        FROM transactions
        GROUP BY isFraud
        ORDER BY isFraud
    """).show(truncate=False)

    # ==========================================
    # 4. GIAN LẬN THEO LOẠI GIAO DỊCH
    # ==========================================
    print("\n" + "=" * 70)
    print("4. TỶ LỆ GIAN LẬN THEO LOẠI GIAO DỊCH")
    print("=" * 70)

    spark.sql("""
        SELECT
            type,
            COUNT(*) AS total_transactions,
            SUM(isFraud) AS fraud_transactions,
            ROUND(
                SUM(isFraud) * 100.0 / COUNT(*),
                4
            ) AS fraud_rate_percent
        FROM transactions
        GROUP BY type
        ORDER BY fraud_transactions DESC
    """).show(truncate=False)

    # ==========================================
    # 5. THỐNG KÊ SỐ TIỀN
    # ==========================================
    print("\n" + "=" * 70)
    print("5. THỐNG KÊ SỐ TIỀN GIAO DỊCH")
    print("=" * 70)

    spark.sql("""
        SELECT
            isFraud,
            ROUND(MIN(amount), 2) AS min_amount,
            ROUND(AVG(amount), 2) AS avg_amount,
            ROUND(MAX(amount), 2) AS max_amount,
            ROUND(SUM(amount), 2) AS total_amount
        FROM transactions
        GROUP BY isFraud
        ORDER BY isFraud
    """).show(truncate=False)

    # ==========================================
    # 6. PHÂN BỐ FRAUD THEO THỜI GIAN
    # ==========================================
    print("\n" + "=" * 70)
    print("6. PHÂN BỐ GIAN LẬN THEO STEP")
    print("=" * 70)

    spark.sql("""
        SELECT
            step,
            COUNT(*) AS total_transactions,
            SUM(isFraud) AS fraud_transactions
        FROM transactions
        GROUP BY step
        HAVING SUM(isFraud) > 0
        ORDER BY fraud_transactions DESC
        LIMIT 20
    """).show(truncate=False)

    # ==========================================
    # 7. MẪU TRANSFER -> CASH_OUT
    # ==========================================
    print("\n" + "=" * 70)
    print("7. MẪU TRANSFER -> CASH_OUT")
    print("=" * 70)

    spark.sql("""
        SELECT
            t.step AS transfer_step,
            c.step AS cashout_step,
            t.nameOrig AS transfer_origin,
            t.nameDest AS intermediate_account,
            c.nameDest AS final_destination,
            ROUND(t.amount, 2) AS transfer_amount,
            ROUND(c.amount, 2) AS cashout_amount,
            t.isFraud AS transfer_fraud,
            c.isFraud AS cashout_fraud
        FROM transactions t
        JOIN transactions c
            ON t.nameDest = c.nameOrig
        WHERE t.type = 'TRANSFER'
          AND c.type = 'CASH_OUT'
          AND c.step >= t.step
          AND c.step <= t.step + 1
        LIMIT 20
    """).show(truncate=False)

    # ==========================================
    # 8. KIỂM TRA FLAGGED FRAUD
    # ==========================================
    print("\n" + "=" * 70)
    print("8. SO SÁNH isFraud VÀ isFlaggedFraud")
    print("=" * 70)

    spark.sql("""
        SELECT
            isFraud,
            isFlaggedFraud,
            COUNT(*) AS total
        FROM transactions
        GROUP BY isFraud, isFlaggedFraud
        ORDER BY isFraud, isFlaggedFraud
    """).show(truncate=False)

    print("\n" + "=" * 70)
    print("HOÀN THÀNH EDA")
    print("=" * 70)

    spark.stop()


if __name__ == "__main__":
    main()