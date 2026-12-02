# %%
from pyspark.sql import SparkSession  # noqa: E402

spark = SparkSession.builder.remote("sc://127.0.0.1:15002").getOrCreate()

# %%
spark.sql("SELECT 1").show()

# %%
print(f"server Spark version {spark.version}")
# %%
