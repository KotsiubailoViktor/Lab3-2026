from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, TimestampType, DoubleType, StructType, StructField

def full_function(free_slots: int) -> int:
    """
    Визначає, чи станція знаходиться в заповненому стані на основі кількості вільних слотів.
    """
    if free_slots == 0:
        return 1
    else:
        return 0

def read_register_data(spark: SparkSession, input_path: str) -> DataFrame:
    # Описуємо структуру (схему) для файлу register.csv
    schema = StructType([
        StructField("stationId", IntegerType(), True),
        StructField("timestamp", TimestampType(), True),
        StructField("usedslots", IntegerType(), True),
        StructField("freeslots", IntegerType(), True)
    ])
    # Читаємо з роздільником табуляція (\t)
    return spark.read.option("header", "true") \
                     .option("delimiter", "\t") \
                     .schema(schema) \
                     .csv(input_path)

def filter_corrupted_data(df: DataFrame) -> DataFrame:
    # Видаляємо рядки, де одночасно free_slots = 0 та used_slots = 0
    return df.filter(~((F.col("freeslots") == 0) & (F.col("usedslots") == 0)))

def create_timeslot_status_df(df: DataFrame) -> DataFrame:
    # Створюємо потрібні колонки: день тижня (EE), година (hour) та статус заповненості
    return df.select(
        F.col("stationId").alias("station"),
        F.date_format(F.col("timestamp"), "EE").alias("dayofweek"),
        F.hour(F.col("timestamp")).alias("hour"),
        # Використовуємо логіку: якщо freeslots == 0, то 1 (повна), інакше 0
        F.when(F.col("freeslots") == 0, 1).otherwise(0).alias("fullstatus")
    )

def calculate_criticality(df: DataFrame) -> DataFrame:
    # Групуємо за станцією та часом, рахуємо середнє арифметичне статусу
    return df.groupBy("station", "dayofweek", "hour") \
             .agg(F.avg("fullstatus").alias("criticality"))

def filter_by_threshold(df: DataFrame, threshold: float = 0.25) -> DataFrame:
    # Залишаємо лише ті записи, де критичність вища за поріг (напр. 0.25)
    return df.filter(F.col("criticality") > threshold)

def read_stations_data(spark: SparkSession, input_path: str) -> DataFrame:
    # Описуємо схему для файлу stations.csv
    schema = StructType([
        StructField("id", IntegerType(), True),
        StructField("longitude", DoubleType(), True),
        StructField("latitude", DoubleType(), True),
        StructField("name", F.StringType(), True)
    ])
    return spark.read.option("header", "true") \
                     .option("delimiter", "\t") \
                     .schema(schema) \
                     .csv(input_path)

def join_with_stations(critical_df: DataFrame, stations_df: DataFrame) -> DataFrame:
    # Об'єднуємо по ID станції (в одній таблиці це 'station', в іншій 'id')
    return critical_df.join(stations_df, critical_df.station == stations_df.id, "inner")

def sort_and_save_results(df: DataFrame, output_path: str) -> None:
    # Сортуємо згідно з вимогами ТЗ
    sorted_df = df.sort(
        F.col("criticality").desc(),
        F.col("station").asc(),
        F.col("dayofweek").asc(),
        F.col("hour").asc()
    ).select(
        "station", "dayofweek", "hour", "criticality", "longitude", "latitude"
    )
    
    # Зберігаємо у форматі CSV з заголовками
    sorted_df.write.mode("overwrite").option("header", "true").csv(output_path)
