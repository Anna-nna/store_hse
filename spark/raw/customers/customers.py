import os

from pyspark.sql import SparkSession


PG = dict(
    host='postgres',
    port=5432,
    dbname=os.environ.get('POSTGRES_DB'),
    user=os.environ.get('POSTGRES_USER'),
    password=os.environ.get('POSTGRES_PASSWORD'),
)

BUCKET = 'de-course'
CUSTOMERS_PATH = f"s3a://{BUCKET}/raw/customers"

spark = (
    SparkSession.builder
    .config("spark.hadoop.fs.s3a.endpoint", os.environ.get('MINIO_ENDPOINT'))
    .config("spark.hadoop.fs.s3a.access.key", os.environ.get('MINIO_ROOT_USER'))
    .config("spark.hadoop.fs.s3a.secret.key", os.environ.get('MINIO_ROOT_PASSWORD'))
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

jdbc = dict(
    url=f"jdbc:postgresql://{PG['host']}:{PG['port']}/{PG['dbname']}",
    user=PG['user'],
    password=PG['password'],
    driver='org.postgresql.Driver',
)

# Полный снимок справочника - все колонки таблицы.
#
# Почему не применяется условие "данные меняются до 3 дней" (окно [LOAD_DATE - 3 дня; LOAD_DATE)):
#   справочник маленький, а registered_at - это дата регистрации клиента, а не дата изменения записи.
#   Атрибуты клиента (city, acquisition_channel) могут поменяться у клиента, зарегистрированного
#   сколько угодно давно, поэтому окно по registered_at их не поймало бы. Дешевле и надёжнее
#   перечитать справочник целиком.
#
# Почему не нужна проверка sink_has_data: ветвления "первый запуск / инкремент" нет - при каждом
#   запуске выполняется один и тот же полный снимок, а mode("overwrite") заменяет данные целиком
#   (в пустой приёмник тоже). Нет where -> нечего переключать.
# where не нужен (полный снимок), поэтому он отсутствует в query.
query = """
    SELECT customer_id
         , registered_at
         , city
         , acquisition_channel
    FROM public.customers
"""

df_customers = (
    spark.read.format("jdbc")
    .option("query", query)
    .options(**jdbc)
    .load()
)

# Запись без partitionBy: таблица маленькая, партиционировать нечего (нет естественной колонки-даты,
# по которой читают окно). Полная перезапись -> повторный запуск не создаёт дубликатов.
(
    df_customers.write
    .format("parquet")
    .mode("overwrite")
    .save(CUSTOMERS_PATH)
)

print(f"Сохранено: {CUSTOMERS_PATH}, строк: {spark.read.parquet(CUSTOMERS_PATH).count()}")
