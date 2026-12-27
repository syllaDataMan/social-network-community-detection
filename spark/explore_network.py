from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count

root = Path(__file__).resolve().parents[1]

spark = (
    SparkSession.builder
    .appName("SocialNetworkExploration")
    .master("local[2]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    users = spark.read.csv(
        str(root / "data/sample/users.csv"),
        header=True, inferSchema=True
    )
    edges = spark.read.csv(
        str(root / "data/sample/edges.csv"),
        header=True, inferSchema=True
    )

    print("Nombre d'utilisateurs :", users.count())
    print("Nombre de relations :", edges.count())

    users.show()
    edges.show()

    degrees = (
        edges.select(col("source").alias("user_id"))
        .union(edges.select(col("target").alias("user_id")))
        .groupBy("user_id")
        .agg(count("*").alias("nombre_relations"))
    )

    users.join(degrees, "user_id", "left").fillna(
        0, subset=["nombre_relations"]
    ).orderBy("user_id").show()

finally:
    spark.stop()