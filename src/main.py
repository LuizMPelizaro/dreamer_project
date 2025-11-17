from pyspark.sql import SparkSession

from src.transform.bronze import explode_timeseries_json
from src.utils.spark_utils import create_spark_session, save_iceberg_table
import os
os.environ.pop("HADOOP_HOME", None)

if __name__ == "__main__":
    spark = (
        SparkSession.builder
        .master("local[*]")
        .appName("CheckSpark")
        # Hadoop AWS + AWS SDK (necessário para S3/MinIO)
        .config(
            "spark.jars.packages",
            "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262,org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2"
        )
        .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lakehouse.type", "hadoop")
        .config("spark.sql.catalog.lakehouse.warehouse", "s3a://lakehouse")
        .config("spark.hadoop.fs.s3a.endpoint", "http://localhost:9000")
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem")
        .config("spark.hadoop.fs.permissions.umask-mode", "000")
        .config("spark.hadoop.hadoop.security.authorization", "false")
        .config("spark.hadoop.mapreduce.fileoutputcommitter.marksuccessfuljobs", "false")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.local.dir", "C:/Users/Tango/PycharmProjects/dreamer_project/tmp")
        .config("hadoop.tmp.dir", "C:/Users/Tango/PycharmProjects/dreamer_project/tmp")

        .getOrCreate()
    )

    # spark = create_spark_session("GenericSparkApp", config)
    json_df = "s3a://intraday/intraday.json"
    df_final = explode_timeseries_json(spark, json_path=json_df)
    save_iceberg_table(spark, df_final,'intraday_broze',['2_symbol','timestamp'],['2_symbol','timestamp'],'lakehouse')
    df_final.show()
