import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, desc, sum, lower, unix_timestamp, when, concat, lit, rank
from config import DB_CONFIG, JDBC_URL, CONNECTION_PROPERTIES, TABLES_TO_LOAD, SPARK_CONFIG

os.environ['HADOOP_HOME'] = SPARK_CONFIG['hadoop_home']
os.environ['PYSPARK_PYTHON'] = sys.executable
os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable

script_dir = os.path.dirname(os.path.abspath(__file__))
log4j_path = os.path.join(script_dir, 'log4j2.properties')

spark = SparkSession.builder \
    .appName(SPARK_CONFIG['app_name']) \
    .config("spark.jars", SPARK_CONFIG['postgres_jdbc_jar']) \
    .config("spark.driver.extraJavaOptions", f"-Dlog4j.configuration=file:///{log4j_path.replace('\\', '/')}") \
    .getOrCreate()

print("Spark Session успешно создана!")

dfs = {}
print("Загрузка таблиц из PostgreSQL...")
for table_name in TABLES_TO_LOAD:
    print(f"  - Загрузка таблицы: {table_name}")
    dfs[table_name] = spark.read \
        .jdbc(url=JDBC_URL, table=table_name, properties=CONNECTION_PROPERTIES) \
        .cache()

print("Все таблицы успешно загружены и кэшированы.")


# Вывести количество фильмов в каждой категории, отсортировать по убыванию.
print("Количество фильмов в каждой категории:")
film_category_df = dfs['film_category']
films_in_each_category_df = film_category_df.groupBy("category_id").agg(count("film_id").alias("film_count")).orderBy(col("film_count").desc())
films_in_each_category_df.show()

# #Вывести 10 актеров, чьи фильмы большего всего арендовали, отсортировать по убыванию.
print("10 актеров, чьи фильмы большего всего арендовали:")
actor_df = dfs['actor']
most_rented_actors_df = actor_df.join(dfs['film_actor'], on = 'actor_id')\
                    .join(dfs['inventory'], on = 'film_id')\
                    .join(dfs['rental'], on = 'inventory_id')\
                    .groupby(col('actor_id'), col('first_name'),col('last_name'))\
                    .agg(count('rental_id').alias('rental_count'))\
                    .orderBy(desc('rental_count')).limit(10)\
                    .select('actor_id','first_name','last_name','rental_count')
most_rented_actors_df.show()
print("Категория фильмов, на которую потратили больше всего денег:")

# # Вывести категорию фильмов, на которую потратили больше всего денег
payment_df = dfs['payment']
category_df = dfs['category']
film_category_df = dfs['film_category']

payment_with_category_id = payment_df \
    .join(dfs['rental'], 'rental_id') \
    .join(dfs['inventory'], 'inventory_id') \
    .join(film_category_df, 'film_id')

category_payments = payment_with_category_id \
    .groupBy('category_id') \
    .agg(sum('amount').alias('total_payment'))

result_df = category_payments \
    .join(category_df, 'category_id') \
    .select('name') \
    .orderBy(desc('total_payment'))
#.select('name', 'total_payment')
result_df = result_df.limit(1)
result_df.show()


#Вывести названия фильмов, которых нет в inventory.

films_df = dfs['film'].select('film_id', 'title')
films_in_inventory = dfs['inventory'].select('film_id').distinct()
films_not_in_inventory = films_df.join(
    films_in_inventory,
    on='film_id',
    how='left_anti'
).select('title')
print("Фильмы, которых нет в inventory:")
films_not_in_inventory.show(truncate=False)

# Вывести топ 3 актеров, которые больше всего появлялись в фильмах в категории “Children”.
# Если у нескольких актеров одинаковое кол-во фильмов, вывести всех.

children_category_id = dfs['category'].filter(col('name') == 'Children').select('category_id').first()[0]

children_actors = dfs['actor'].join(dfs['film_actor'], 'actor_id') \
    .join(dfs['film_category'], 'film_id') \
    .filter(col('category_id') == children_category_id) \
    .groupBy(col('actor_id'), col('first_name'), col('last_name')) \
    .agg(count('film_id').alias('film_count')) \
    .orderBy(desc('film_count'))

top3_actors = children_actors.limit(3)

max_count = top3_actors.select('film_count').first()[0]
all_top_actors = children_actors.filter(col('film_count') == max_count)

print("Топ 3 актера в детской категории:")
all_top_actors.show(truncate=False)


# Вывести города с количеством активных и неактивных клиентов (активный — customer.active = 1).
# Отсортировать по количеству неактивных клиентов по убыванию.

city_df = dfs['city']
customer_df = dfs['customer']

# Assuming that 'address_id' is the foreign key to 'city_id' in the customer table
customer_with_city = customer_df.join(dfs['address'], 'address_id') \
    .join(city_df, 'city_id')

active_customers_by_city = customer_with_city.filter(col('active') == 1) \
    .groupBy('city') \
    .agg(count('customer_id').alias('active_count'))

inactive_customers_by_city = customer_with_city.filter(col('active') == 0) \
    .groupBy('city') \
    .agg(count('customer_id').alias('inactive_count'))

customer_counts_by_city = active_customers_by_city.join(
    inactive_customers_by_city,
    'city',
    'outer'
).na.fill(0)

result_df = customer_counts_by_city.select('city', 'active_count', 'inactive_count') \
    .orderBy(desc('inactive_count'))

print("Города с количеством активных и неактивных клиентов:")
result_df.show(truncate=False) #, n = result_df.count()


#Вывести категорию фильмов, у которой самое большое кол-во часов суммарной аренды в городах (customer.address_id в этом city),
# и которые начинаются на букву "a". Тоже самое сделать для городов в которых есть символ "-".

# Города, начинающиеся на букву "a"
cities_starting_with_a = dfs['city'].filter(lower(col('city')).startswith('a'))

rental_hours_by_category_a = dfs['rental'] \
    .join(dfs['customer'], 'customer_id') \
    .join(dfs['address'], 'address_id') \
    .join(cities_starting_with_a, 'city_id') \
    .join(dfs['inventory'], 'inventory_id') \
    .join(dfs['film_category'], 'film_id') \
    .join(dfs['category'], 'category_id') \
    .join(dfs['film'], 'film_id') \
    .withColumn('rental_hours',
                (unix_timestamp(col('return_date')) - unix_timestamp(col('rental_date'))) / 3600) \
    .groupBy('category_id', 'name') \
    .agg(sum('rental_hours').alias('total_rental_hours')) \
    .orderBy(desc('total_rental_hours'))

print("Категория с наибольшим количеством часов аренды в городах, начинающихся на 'a':")
rental_hours_by_category_a.select('name', 'total_rental_hours').limit(1).show()

# Города, содержащие символ "-"
cities_with_dash = dfs['city'].filter(col('city').contains('-'))

rental_hours_by_category_dash = dfs['rental'] \
    .join(dfs['customer'], 'customer_id') \
    .join(dfs['address'], 'address_id') \
    .join(cities_with_dash, 'city_id') \
    .join(dfs['inventory'], 'inventory_id') \
    .join(dfs['film_category'], 'film_id') \
    .join(dfs['category'], 'category_id') \
    .join(dfs['film'], 'film_id') \
    .withColumn('rental_hours',
                (unix_timestamp(col('return_date')) - unix_timestamp(col('rental_date'))) / 3600) \
    .groupBy('category_id', 'name') \
    .agg(sum('rental_hours').alias('total_rental_hours')) \
    .orderBy(desc('total_rental_hours'))

print("Категория с наибольшим количеством часов аренды в городах, содержащих '-':")
rental_hours_by_category_dash.select('name', 'total_rental_hours').limit(1).show()
