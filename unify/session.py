from pyspark.sql import SparkSession


def create_session() -> SparkSession:
    spark = (
        SparkSession.builder.appName("disjonova-unify").master("local[4]")
        .config("spark.driver.memory", "2g").config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")  # small volume: the default of 200 would only create tiny files
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark
