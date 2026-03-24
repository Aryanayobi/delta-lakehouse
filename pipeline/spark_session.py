from pyspark.sql import SparkSession


def get_spark(app_name: str = "DeltaLakehouse") -> SparkSession:
    """
    Build and return a SparkSession configured for Delta Lake.

    Delta Lake requires:
      - the delta-core JAR (pulled automatically via --packages)
      - the SQL extensions registered
      - the Delta catalog configured
    """
    spark = (
        SparkSession.builder
        .appName(app_name)
        # Delta Lake package — matches Spark 3.5 + Scala 2.12
        .config("spark.jars.packages", "io.delta:delta-core_2.12:2.4.0")
        # Register Delta SQL extensions (MERGE, OPTIMIZE, etc.)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        # Use Delta catalog as the default catalog
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        # Store Delta logs alongside the data
        .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
        # Reasonable defaults for local/Docker single-node
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.driver.memory", "2g")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")
    return spark
