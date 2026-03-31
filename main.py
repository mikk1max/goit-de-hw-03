from pyspark.sql import SparkSession
from pyspark.sql.functions import col, round, sum as _sum

# Ініціалізація SparkSession
spark = SparkSession.builder \
    .appName("GoIT_DE_HW_03") \
    .getOrCreate()

print("--- Етап 1: Завантаження даних ---")
users_df = spark.read.csv("users.csv", header=True, inferSchema=True)
purchases_df = spark.read.csv("purchases.csv", header=True, inferSchema=True)
products_df = spark.read.csv("products.csv", header=True, inferSchema=True)

users_df.show(5)
purchases_df.show(5)
products_df.show(5)

print("--- Етап 2: Очищення даних ---")
users_cleaned = users_df.dropna()
purchases_cleaned = purchases_df.dropna()
products_cleaned = products_df.dropna()

print(f"Користувачів до: {users_df.count()}, після: {users_cleaned.count()}")
print(f"Покупок до: {purchases_df.count()}, після: {purchases_cleaned.count()}")
print(f"Продуктів до: {products_df.count()}, після: {products_cleaned.count()}")


print("--- Етап 3: Загальна сума покупок за категоріями ---")
# Спочатку об'єднуємо покупки з продуктами
purchases_products_df = purchases_cleaned.join(products_cleaned, "product_id")

# Рахуємо витрати для кожної покупки (quantity * price)
purchases_products_df = purchases_products_df.withColumn("total_amount", col("quantity") * col("price"))

# Групуємо за категорією та рахуємо суму
category_totals_df = purchases_products_df.groupBy("category") \
    .agg(round(_sum("total_amount"), 2).alias("total_spending"))

category_totals_df.show()


print("--- Етап 4: Сума покупок за категоріями для віку 18-25 ---")
# Об'єднуємо з таблицею користувачів, щоб отримати вік
full_df = purchases_products_df.join(users_cleaned, "user_id")

# Фільтруємо користувачів віком від 18 до 25 років включно
young_users_df = full_df.filter((col("age") >= 18) & (col("age") <= 25))

# Групуємо за категорією та рахуємо суму
young_category_totals_df = young_users_df.groupBy("category") \
    .agg(round(_sum("total_amount"), 2).alias("total_spending_18_25"))

young_category_totals_df.show()


print("--- Етап 5: Частка покупок за категоріями для віку 18-25 ---")
# Знаходимо загальну суму всіх покупок для цієї вікової категорії
total_spending_all_18_25 = young_category_totals_df.select(_sum("total_spending_18_25")).collect()[0][0]

# Рахуємо відсоток та округлюємо до двох знаків після коми
percentage_df = young_category_totals_df.withColumn(
    "percentage",
    round((col("total_spending_18_25") / total_spending_all_18_25) * 100, 2)
)

percentage_df.show()


print("--- Етап 6: Топ 3 категорії з найвищим відсотком витрат (18-25 років) ---")
top_3_categories_df = percentage_df.orderBy(col("percentage").desc()).limit(3)

top_3_categories_df.show()

spark.stop()