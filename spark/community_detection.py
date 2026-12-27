from pathlib import Path

from pyspark.ml.clustering import KMeans
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count


ROOT = Path(__file__).resolve().parents[1]

spark = (
    SparkSession.builder
    .appName("CommunityDetection")
    .master("local[2]")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    users = spark.read.csv(
        str(ROOT / "data/sample/users.csv"),
        header=True,
        inferSchema=True,
    )

    edges = spark.read.csv(
        str(ROOT / "data/sample/edges.csv"),
        header=True,
        inferSchema=True,
    )

    # Chaque relation contribue au degré de ses deux utilisateurs.
    degrees = (
        edges.select(col("source").alias("user_id"))
        .union(edges.select(col("target").alias("user_id")))
        .groupBy("user_id")
        .agg(count("*").alias("nombre_relations"))
    )

    profiles = (
        users.join(degrees, "user_id", "left")
        .fillna(0, subset=["nombre_relations"])
    )

    # Spark ML attend les caractéristiques dans un vecteur.
    assembler = VectorAssembler(
        inputCols=["nombre_relations"],
        outputCol="features",
    )
    prepared = assembler.transform(profiles)

    # K=2 est choisi pour cette première démonstration.
    kmeans = KMeans(
        k=2,
        seed=42,
        featuresCol="features",
        predictionCol="groupe",
    )

    model = kmeans.fit(prepared)
    results = model.transform(prepared)

    print("\n=== Groupes d'utilisateurs ===")
    results.select(
        "user_id",
        "name",
        "nombre_relations",
        "groupe",
    ).orderBy("groupe", "user_id").show()

    print("\n=== Centres des groupes ===")
    for index, center in enumerate(model.clusterCenters()):
        print(f"Groupe {index} : {center[0]:.2f} relations")

finally:
    spark.stop()