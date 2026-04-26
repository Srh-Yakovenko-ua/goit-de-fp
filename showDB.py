from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import SparkSession
from pyspark.sql.functions import to_json, struct
from pyspark.sql.functions import from_json
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

from configs import kafka_config
import os

# # Налаштування конфігурації SQL бази даних
jdbc_url = "jdbc:mysql://217.61.57.46:3306/olympic_dataset"
jdbc_table = "athlete_event_results"
jdbc_table_bio = "olympic_dataset.athlete_bio"
jdbc_user = "neo_data_admin"
jdbc_password = "Proyahaxuqithab9oplp"

# username = 'neo_data_admin' # set login :o:
# password = 'Proyahaxuqithab9oplp'               # set password :o:
# host = '217.61.57.46'
# port = '3306'
# db_name = 'olympic_dataset'

# # Створення Spark сесії
spark = SparkSession.builder \
    .config("spark.jars", "mysql-connector-j-8.0.32.jar") \
    .appName("JDBCToKafka") \
    .getOrCreate()




df_mysql_10 = (
    spark.read
    .format("jdbc")
    .option("url", jdbc_url)
    .option(
        "dbtable",
        "(SELECT * FROM athlete_statistics_rdd LIMIT 10) t"
    )
    .option("user", jdbc_user)
    .option("password", jdbc_password)
    .option("driver", "com.mysql.cj.jdbc.Driver")
    .load()
)

df_mysql_10.show(truncate=False)
