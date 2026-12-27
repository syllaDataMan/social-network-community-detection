from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, least, greatest


ROOT = Path(__file__).resolve().parents[1]

spark = (
    SparkSession.builder
    .appName("LinkPrediction")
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

    # Ajouter les deux sens pour représenter les amitiés réciproques.
    friendships = (
        edges.select(
            col("source").alias("user_id"),
            col("target").alias("friend_id"),
        )
        .union(
            edges.select(
                col("target").alias("user_id"),
                col("source").alias("friend_id"),
            )
        )
        .distinct()
    )

    # Associer les utilisateurs qui ont un ami en commun.
    left = friendships.alias("left")
    right = friendships.alias("right")

    candidates = (
        left.join(
            right,
            col("left.friend_id") == col("right.friend_id"),
        )
        .where(col("left.user_id") < col("right.user_id"))
        .select(
            col("left.user_id").alias("user_a"),
            col("right.user_id").alias("user_b"),
            col("left.friend_id").alias("common_friend"),
        )
    )

    scores = candidates.groupBy("user_a", "user_b").agg(
        count("common_friend").alias("amis_communs")
    )

    # Mettre les relations existantes dans le même ordre que les paires.
    existing_edges = edges.select(
        least("source", "target").alias("user_a"),
        greatest("source", "target").alias("user_b"),
    ).distinct()

    suggestions = scores.join(
        existing_edges,
        on=["user_a", "user_b"],
        how="left_anti",
    )

    # Ajouter les noms pour faciliter la lecture.
    users_a = users.select(
        col("user_id").alias("user_a"),
        col("name").alias("nom_a"),
    )
    users_b = users.select(
        col("user_id").alias("user_b"),
        col("name").alias("nom_b"),
    )

    results = (
        suggestions.join(users_a, "user_a")
        .join(users_b, "user_b")
        .select("user_a", "nom_a", "user_b", "nom_b", "amis_communs")
        .orderBy(col("amis_communs").desc(), "user_a", "user_b")
    )

    print("\n=== Suggestions de relations ===")
    results.show(truncate=False)

finally:
    spark.stop()