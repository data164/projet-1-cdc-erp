# Airflow, plus the same Spark and Java 17 as the unification image: the tasks run the same code everywhere
FROM apache/airflow:3.4.1-python3.12
COPY --from=apache/spark:4.2.1-scala2.13-java17-python3-ubuntu /opt/java/openjdk /opt/java/openjdk
COPY --from=apache/spark:4.2.1-scala2.13-java17-python3-ubuntu /opt/spark /opt/spark
ENV JAVA_HOME=/opt/java/openjdk SPARK_HOME=/opt/spark PYSPARK_PYTHON=python3 PYTHONDONTWRITEBYTECODE=1
