# Databricks notebook source
from pyspark.sql import functions as F
from delta.tables import DeltaTable


# COMMAND ----------

# MAGIC %run ./utilities

# COMMAND ----------

print(bronze_schema)

# COMMAND ----------

dbutils.widgets.text("catalog","fmcg","Catalog")
dbutils.widgets.text("data_source","customers","Data Source")


# COMMAND ----------

# MAGIC %md
# MAGIC In future if you want change the data source value we can use those widgets

# COMMAND ----------

catalog=dbutils.widgets.get("catalog")
data_source=dbutils.widgets.get("data_source")

print(catalog,data_source)

# COMMAND ----------

df=spark.read.table('fmcg.default.cus')

# COMMAND ----------

df.write\
    .format("delta")\
        .option("delta.enableChangeDataFeed","true")\
            .mode("overwrite")\
                .saveAsTable(f"{catalog}.{bronze_schema}.{data_source}")

# COMMAND ----------

# MAGIC %md
# MAGIC **Silver Processing**

# COMMAND ----------

df_bronze=spark.sql(f"Select * from {catalog}.{bronze_schema}.{data_source}")
df_bronze.display()

# COMMAND ----------

df_bronze.limit(5).display()
#or
df_bronze.show(5)

# COMMAND ----------

df_bronze.printSchema()

# COMMAND ----------

df_dup=df_bronze.groupBy("customer_id").count().where("count>1")
df_dup.display()

# COMMAND ----------

df_silver=df_bronze.dropDuplicates(['customer_id'])
df_silver.display()

# COMMAND ----------

df_silver = df_silver.withColumn("customer_name", F.trim(F.col("customer_name")))


df_silver = df_silver.withColumn("city", F.trim(F.col("city")))
df_silver.display()

# COMMAND ----------

df_silver = df_silver.withColumn(
    "city",
    F.when(F.col("city").startswith("Hyd"), F.lit("Hyderabad"))
     .when(F.col("city").startswith("Ben"), F.lit("Bengaluru"))
     .when(F.col("city").startswith("New"), F.lit("New Delhi"))
     .otherwise(F.col("city"))
)

df_silver.display()

# COMMAND ----------

df_silver.select('city').distinct().show()

# COMMAND ----------

df_silver=df_silver.withColumn(
    "customer_name",F.when(F.col("customer_name").isNull(),None)
                            .otherwise(F.initcap("customer_name"))
)
df_silver.select("customer_name").show()


# COMMAND ----------

# MAGIC %sql
# MAGIC select customer_id from fmcg.default.cus

# COMMAND ----------

null_city_customers=df_silver.filter(F.col("city").isNull()).select("customer_name").collect()
cu_li=[row["customer_name"] for row in null_city_customers]
cu_li


# COMMAND ----------

#creating dataframe to give city names 
cus_city_fix={
    789403:'New Delhi',
    789420: "Bengaluru",
    789603: "Hyderabad",
    789521: "Hyderabad"
}
df_fix=spark.createDataFrame(
    [(k,v) for k,v in cus_city_fix.items()],
    ['customer_id',"fix_city"]
)

display(df_fix)

# COMMAND ----------

df_silver=df_silver.join(df_fix,'customer_id','left').withColumn(
    'city', F.coalesce('city','fix_city')    #Replace NULL with fix_city
    ).drop('fix_city')

# COMMAND ----------

display(df_silver)

# COMMAND ----------

df_silver=df_silver.withColumn("customer_id", F.col("customer_id").cast("string"))
print(df_silver.printSchema())

# COMMAND ----------

df_silver= (
    df_silver
    .withColumn(
        "customer",
        F.concat_ws("-","customer_name", F.coalesce(F.col("city"), F.lit("Unknown")))
    )
    .withColumn("market",F.lit("India"))
    .withColumn("platform",F.lit("Sports Bar"))
    .withColumn("channel",F.lit("Acquisition"))
)

# COMMAND ----------

display(df_silver)

# COMMAND ----------

df_silver.write\
    .format("delta")\
        .option("delta.enableChangeDatafeed", "true") \
            .mode("overwrite") \
                .saveAsTable(f"{catalog}.{silver_schema}.{data_source}")

# COMMAND ----------

# MAGIC %md
# MAGIC GOLD PROCESSING

# COMMAND ----------

df_silver= spark.sql(f"SELECT * from {catalog}.{silver_schema}.{data_source};")

df_gold=df_silver.select("customer_id", "customer_name","city","customer","market","platform","channel")

# COMMAND ----------

df_gold.write\
    .format("delta")\
        .option("delta.enableChangeDatafeed", "true") \
            .mode("overwrite") \
                .saveAsTable(f"{catalog}.{gold_schema}.sb_dim_{data_source}")

# COMMAND ----------

delta_table=DeltaTable.forName(spark, "fmcg.gold.dim_customers")
df_child_customers=spark.table("fmcg.gold.sb_dim_customers").select(
    F.col("customer_id").alias('customer_code'),
    "customer",
    "market",
    "platform",
    "channel"
)


# COMMAND ----------

delta_table.alias("target").merge(
    source=df_child_customers.alias("source"),
    condition="target.customer_code = source.customer_code"
).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()