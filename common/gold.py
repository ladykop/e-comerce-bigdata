from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def with_week(df: DataFrame, ts_col: str) -> DataFrame:
    """Ajoute la colonne 'week' (lundi de la semaine)."""
    return df.withColumn("week", F.to_date(F.date_trunc("week", ts_col)))


def weekly_metrics(df: DataFrame, units, revenue, order_id: str = "order_id") -> DataFrame:
    """Ventes hebdomadaires par catégorie. Utilisée par la voie batch ET la voie speed.

    df doit contenir 'week' et 'category'.
    units et revenue sont des expressions Spark (ex. F.col('quantity'))."""
    return (
        df.groupBy("week", "category")
        .agg(
            F.sum(units).alias("units"),
            F.countDistinct(order_id).alias("orders"),
            F.round(F.sum(revenue), 2).alias("revenue"),
        )
        .withColumn("avg_price", F.round(F.col("revenue") / F.col("units"), 2))
    )