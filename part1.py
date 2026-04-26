from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import SparkSession
from pyspark.sql.functions import to_json, struct
from pyspark.sql.functions import from_json
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

from configs import kafka_config
import os

os.environ['PYSPARK_SUBMIT_ARGS'] = \
    '--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 pyspark-shell'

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

spark.sparkContext.setLogLevel("ERROR")
#task1

# Читання даних з SQL бази даних
bio_df = spark.read.format('jdbc').options(
    url=jdbc_url,
    driver='com.mysql.jdbc.Driver',  #  'com.mysql.cj.jdbc.Driver'
    dbtable=jdbc_table_bio,#f"(SELECT * FROM {jdbc_table_bio} LIMIT 10) AS tmp",
    user=jdbc_user,
    password=jdbc_password) \
    .load()

bio_df.show()
num_rows = bio_df.count()
print(f"Количество строк bio_df: {num_rows}")
#task2
from pyspark.sql import functions as F

bio_df_clean = bio_df.select(
    "athlete_id",
    F.col("height").cast("double").alias("height"),
    F.col("weight").cast("double").alias("weight"),
    "sex"
).filter(
    F.col("height").isNotNull() &
    F.col("weight").isNotNull()
)

bio_df_clean.show()
num_rows =bio_df_clean.count()
print(f"Количество строк bio_df_clean: {num_rows}")
#task3
print("task3")
# Читання даних з SQL бази даних
rez_df = spark.read.format('jdbc').options(
    url=jdbc_url,
    driver='com.mysql.jdbc.Driver',  #  'com.mysql.cj.jdbc.Driver'
    dbtable=jdbc_table,#f"(SELECT * FROM {jdbc_table} LIMIT 1000000) AS tmp"
    user=jdbc_user,
    password=jdbc_password) \
    .load()

rez_df.show()
num_rows =rez_df.count()
print(f"Количество строк rez_df: {num_rows}")
# Преобразуем каждую строку в JSON для Kafka
kafka_df = rez_df.select(to_json(struct([rez_df[x] for x in rez_df.columns])).alias("value"))
print("kafka_df.write")
# Записываем в Kafka
kafka_df.write \
    .format("kafka") \
    .option("kafka.bootstrap.servers", kafka_config['bootstrap_servers'][0]) \
    .option("kafka.security.protocol", "SASL_PLAINTEXT") \
    .option("kafka.sasl.mechanism", "PLAIN") \
    .option("kafka.sasl.jaas.config",
            'org.apache.kafka.common.security.plain.PlainLoginModule required username="admin" password="VawEzo1ikLtrA8Ug8THa";') \
    .option("topic", "athlete_event_results_mds6rdd") \
    .save()



# Схема JSON (пример, подстроить под все колонки CSV)
schema = StructType([
    StructField("edition", StringType()),
    StructField("edition_id", IntegerType()),
    StructField("country_noc", StringType()),
    StructField("sport", StringType()),
    StructField("event", StringType()),
    StructField("result_id", IntegerType()),
    StructField("athlete", StringType()),
    StructField("athlete_id", IntegerType()),
    StructField("pos", StringType()),
    StructField("medal", StringType()),
    StructField("isTeamSport", StringType())
])


print("spark.readStream")
# Читаем поток из Kafka
df_kafka = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", kafka_config['bootstrap_servers'][0]) \
    .option("kafka.security.protocol", "SASL_PLAINTEXT") \
    .option("kafka.sasl.mechanism", "PLAIN") \
    .option("kafka.sasl.jaas.config",
            'org.apache.kafka.common.security.plain.PlainLoginModule required username="admin" password="VawEzo1ikLtrA8Ug8THa";') \
    .option("subscribe", "athlete_event_results_mds6rdd") \
    .option("startingOffsets", "earliest") \
    .option("failOnDataLoss", "false") \
    .option("maxOffsetsPerTrigger", 100) \
    .load()

#-------------------------debug print-------------------------
# print("debug print: df_kafka")
# query_console_df_kafka = df_kafka.writeStream \
#     .format("console") \
#     .option("truncate", False)\
#     .option("numRows", 20) \
#     .outputMode("append") \
#     .start()

# query_console_df_kafka.awaitTermination()



# JSON находится в колонке 'value' в формате bytes → преобразуем в строку и распарсим
df_json = df_kafka.selectExpr("CAST(value AS STRING) as json_str") \
    .select(from_json("json_str", schema).alias("data")) \
    .select("data.*")
  # каждая колонка JSON становится отдельной колонкой

#-------------------------debug print-------------------------
# print("debug print: df_json.show")
# query_console = df_json.writeStream \
#     .format("console") \
#     .option("truncate", False)\
#     .option("numRows", 20) \
#     .outputMode("append") \
#     .start()

# query_console.awaitTermination()



#TASK4
print("tASK4")
from pyspark.sql import functions as F

# Join Kafka-stream данных с биологическими данными

joined_df = df_json.join(
    F.broadcast(bio_df_clean),
    on="athlete_id",
    how="inner"
)


#TASK5
print("tASK5")
result_df = joined_df.groupBy(
    "sport",
    "medal",
    "sex",
    "country_noc"
).agg(
    F.avg("height").alias("avg_height"),
    F.avg("weight").alias("avg_weight")
).withColumn(
    "calculated_at",
    F.current_timestamp()
)


#task 6
print("tASK6")
def write_to_kafka(batch_df, batch_id):
    batch_df.select(
        F.to_json(
            F.struct(
                "sport",
                "medal",
                "sex",
                "country_noc",
                "avg_height",
                "avg_weight",
                "calculated_at"
            )
        ).alias("value")
    ).write \
     .format("kafka") \
    .option("kafka.bootstrap.servers", kafka_config['bootstrap_servers'][0]) \
    .option("kafka.security.protocol", "SASL_PLAINTEXT") \
    .option("kafka.sasl.mechanism", "PLAIN") \
    .option("kafka.sasl.jaas.config",
            'org.apache.kafka.common.security.plain.PlainLoginModule required username="admin" password="VawEzo1ikLtrA8Ug8THa";') \
     .option("topic", "athlete_stats_mds6rdd") \
     .save()


def write_to_mysql(batch_df, batch_id):
    batch_df.write \
        .format("jdbc") \
        .option("url", jdbc_url) \
        .option("dbtable", "athlete_statistics_rdd") \
        .option("user", jdbc_user) \
        .option("password", jdbc_password) \
        .option("driver", "com.mysql.cj.jdbc.Driver") \
        .mode("append") \
        .save()


def foreach_batch_function(df, batch_id):
    # 1. Печать в консоль
    df.show(truncate=False)
    
    # 2. Запись в Kafka
    write_to_kafka(df, batch_id)
    
    # 3. Запись в MySQL
    write_to_mysql(df, batch_id)

query = result_df.writeStream \
    .outputMode("update") \
    .option("checkpointLocation", "/tmp/athlete_stats_checkpoint") \
    .foreachBatch(foreach_batch_function) \
    .start()

query.awaitTermination()


