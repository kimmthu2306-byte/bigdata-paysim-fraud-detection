@echo off
REM ============================================================
REM setup_env.bat
REM ------------------------------------------------------------
REM Thiet lap nhanh cac bien moi truong can thiet de chay
REM PySpark + Hadoop tren Windows, dung chung cho ca nhom.
REM
REM CACH DUNG:
REM   1. Sua 4 duong dan o phan "CAU HINH" ben duoi cho dung
REM      voi may cua BAN (moi thanh vien co the cai o vi tri khac nhau).
REM   2. Moi lan mo CMD moi de lam viec, chi can chay:
REM        setup_env.bat
REM      thay vi go tay tung dong "set".
REM   3. Sau khi chay xong, CMD hien tai da co du bien moi truong,
REM      co the goi thang "pyspark", "spark-submit", "hdfs dfs ..."
REM
REM LUU Y: file nay CHI set bien cho phien CMD hien tai (tam thoi).
REM Dong CMD lai thi phai chay lai. Neu muon set vinh vien, vao
REM System Properties > Environment Variables va tu them cac bien
REM tuong ung (JAVA_HOME, HADOOP_HOME, SPARK_HOME...).
REM ============================================================

REM ---------------------- CAU HINH (SUA O DAY) ----------------------

REM Duong dan JDK 8 tren may ban. Kiem tra bang lenh: where java
set "JAVA_HOME=C:\jdk1.8.0_201"

REM Duong dan cai Hadoop
set "HADOOP_HOME=C:\hadoop-3.3.0"

REM Duong dan virtual environment chua pyspark
set "SPARK_VENV=C:\spark_env"

REM --------------------------------------------------------------------

REM SPARK_HOME tro thang vao pyspark ben trong site-packages cua venv
set "SPARK_HOME=%SPARK_VENV%\lib\site-packages\pyspark"

REM Bat buoc de Spark goi dung Python trong venv, khong bi loi
REM "Python was not found; run without arguments to install..."
set "PYSPARK_PYTHON=%SPARK_VENV%\Scripts\python.exe"
set "PYSPARK_DRIVER_PYTHON=%SPARK_VENV%\Scripts\python.exe"

REM Them vao PATH de goi duoc lenh java, spark-submit, pyspark, hdfs...
set "PATH=%JAVA_HOME%\bin;%SPARK_HOME%\bin;%HADOOP_HOME%\bin;%PATH%"

REM ---------------------- KIEM TRA NHANH ----------------------
echo.
echo ==============================================
echo   Da thiet lap bien moi truong:
echo ==============================================
echo   JAVA_HOME            = %JAVA_HOME%
echo   HADOOP_HOME           = %HADOOP_HOME%
echo   SPARK_HOME             = %SPARK_HOME%
echo   PYSPARK_PYTHON         = %PYSPARK_PYTHON%
echo   PYSPARK_DRIVER_PYTHON  = %PYSPARK_DRIVER_PYTHON%
echo ==============================================
echo.

REM Kiem tra file python.exe trong venv co ton tai khong
if not exist "%PYSPARK_PYTHON%" (
    echo [CANH BAO] Khong tim thay Python tai: %PYSPARK_PYTHON%
    echo   Kiem tra lai duong dan SPARK_VENV o phan cau hinh ben tren.
    echo.
)

REM Kiem tra JAVA_HOME co ton tai khong
if not exist "%JAVA_HOME%\bin\java.exe" (
    echo [CANH BAO] Khong tim thay java.exe tai: %JAVA_HOME%\bin
    echo   Chay lenh "where java" de tim duong dan JDK dung tren may ban.
    echo.
)

REM Kiem tra HADOOP_HOME co ton tai khong
if not exist "%HADOOP_HOME%\bin\winutils.exe" (
    echo [CANH BAO] Khong tim thay winutils.exe tai: %HADOOP_HOME%\bin
    echo   Kiem tra lai duong dan HADOOP_HOME.
    echo.
)

echo Moi truong da san sang. Co the chay: pyspark --version
echo.
