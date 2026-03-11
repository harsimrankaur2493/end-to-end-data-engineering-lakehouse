# Databricks notebook source
from pyspark.sql import functions as f
from delta.tables import DeltaTable

# COMMAND ----------

# MAGIC %run /Workspace/Users/harsimrankaur2493@gmail.com/Consolidated_pipeline/1_setup/utilities

# COMMAND ----------

dbutils.widgets.text('catalog', 'fmcg','catalog')
dbutils.widgets.text('data_source', 'customers','data source')



# COMMAND ----------

data_source=dbutils.widgets.get('data_source')
catalog=dbutils.widgets.get('catalog')

base_path=f's3://sportsbar-dp-hk/{data_source}/*.csv'
print(base_path)

# COMMAND ----------

from pyspark.sql import functions as F
df=(spark.read.format('csv')

.option('header',True)
.option('inferschema', True)
.load(base_path)
.withColumn('read_timestamp', F.current_timestamp())
.select('*','_metadata.file_name', '_metadata.file_size' )
)
display(df.limit(10))

# COMMAND ----------

df.write\
    .format("delta")\
    .option("delta.enableChangeDataFeed", "true")\
        .mode("overwrite")\
        .saveAsTable(f"{catalog}.{bronze_schema}.{data_source}")

        # currently the data is exactly the same as landing 

# COMMAND ----------

# MAGIC %md
# MAGIC ###Silver Processing

# COMMAND ----------


df_bronze=spark.sql(f"select * from {catalog}.{bronze_schema}.{data_source};")
df_bronze.show(10)

# COMMAND ----------

# MAGIC %md
# MAGIC #Silver contains clean data
# MAGIC

# COMMAND ----------

#finding if there are any duplicate customers
df_duplicates=df_bronze.groupBy('customer_id').count().where("count>1")
#or 
df_duplicates2=df_bronze.groupBy('customer_id').count().filter(f.col('count')>1)
df_duplicates2.show(10)

# COMMAND ----------

df_silver=df_bronze.dropDuplicates(['customer_id'])
df_SilverDuplicates=df_silver.groupBy('customer_id').count().filter(f.col('count')>1)
df_SilverDuplicates.show(10)

# COMMAND ----------

#Trimming trailing and leading spaces
display(
    df_silver.filter(f.col('customer_name') != f.trim(f.col('customer_name')))
)

# COMMAND ----------

df_silver = df_silver.withColumn(
    'customer_name' , f.trim(f.col("customer_name"))
)
display(
    df_silver.filter(f.col('customer_name') != f.trim(f.col('customer_name')))
)


# COMMAND ----------

df_silver.select('city').distinct().show()

# COMMAND ----------

city_mapping={
    'Bangalore': 'Bengaluru',
    'Hyderabadd':'Hyderabad',
    'NewDelhee': 'New Delhi',
    'NewDelhi': 'New Delhi',
    'Bengaluruu':'Bengaluru',
    'NewDheli': 'New Delhi'
}

Allowed=["New Delhi", "Bengaluru", "Hyderabad"]

df_silver=(df_silver
.replace(city_mapping,subset=["city"])
.withColumn(
    "city",
    F.when(F.col("city").isNull(), None)
    .when(F.col("city").isin(Allowed), F.col("city"))
)
)

# COMMAND ----------

df_silver.select('city').distinct().show()

# COMMAND ----------

df_silver=(
    df_silver.withColumn(
        "customer_name",
        F.when(F.col("customer_name").isNull(), None)
        .otherwise(F.initcap("customer_name"))
    )
    
)

df_silver.select("customer_name").distinct().show()

#so for typo we have to form mapping , else we can do initcap


# COMMAND ----------

df_silver.filter(F.col('city').isNull()).show(truncate=False)

# COMMAND ----------

#we see a few entries where city is not there for a certain customer , however city is present for other entries for the same customer , so we'll use that to fill this 

null_customer_names=['Sprintx Nutrition', 'Zenathelete Foods', 'Primefuel Nutrition', 'Recovery Lane']
df_silver.filter(f.col('customer_name').isin(null_customer_names)).show(truncate=False)

# COMMAND ----------

customer_city_fix={
    789403:"New Delhi",
    789420: "Bengaluru",
    789521: "Hyderabad",
    789603: "Hyderabad"
}

df_fix=spark.createDataFrame(
    [(k,v) for k, v in customer_city_fix.items()],
    ["customer_id", "fixed_city"] 
)

display(df_fix)



# COMMAND ----------

# now we perform join 
df_silver=(
    df_silver
    .join(df_fix, "customer_id", "left")
    .withColumn(
        "city",
        F.coalesce("city", "fixed_city")        #replace null with fixed city

    )
    .drop("fixed_city")
)

display(df_silver)

# COMMAND ----------

null_customer_names=['Sprintx Nutrition', 'Zenathelete Foods', 'Primefuel Nutrition', 'Recovery Lane']
df_silver.filter(f.col('customer_name').isin(null_customer_names)).show(truncate=False)

# COMMAND ----------

df_silver=df_silver.withColumn("customer_id", f.col("customer_id").cast("string"))
print(df_silver.printSchema())

# COMMAND ----------

df_silver=df_silver.withColumn(
    "customer",
    F.concat_ws("-", "customer_name", F.coalesce(f.col("city"), f.lit("unknown")))
).withColumn("market", f.lit("India")).withColumn("platform", f.lit("Sports Bar")).withColumn("channel", f.lit("Acquisition"))

# COMMAND ----------

df_silver.write\
    .format("delta")\
    .option('delta.enableChangeDataFeed', 'true')\
    .option("mergeSchema", "true")\
    .mode("overwrite")\
    .saveAsTable(f'{catalog}.{silver_schema}.{data_source}')

# COMMAND ----------

# MAGIC %md
# MAGIC ##Gold Processing

# COMMAND ----------

df_silver = spark.sql(f'select * from {catalog}.{silver_schema}.{data_source};')
                      
df_gold=df_silver.select("customer_id", "customer_name", "city","customer", "market", "platform", "channel")

# COMMAND ----------

df_gold.write\
    .format("delta")\
    .option('delta.enableChangeDataFeed', 'true')\
    .mode('overwrite')\
    .saveAsTable(f'{catalog}.{gold_schema}.sb_dim_{data_source}')

# COMMAND ----------

delta_table=DeltaTable.forName(spark,'fmcg.gold.dim_customers')
df_child_customers=spark.table('fmcg.gold.sb_dim_cusotmers').select(
    f.col('customer_id').alias("customer_code"),
    "customer",
    "market",
    "platform",
    "channel"
)

# COMMAND ----------

delta_table.alias('target').merge(
    source=df_child_customers.alias('source'),
    consition='target.csutomer_code = source.customer_code'
).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()    #upsert code 