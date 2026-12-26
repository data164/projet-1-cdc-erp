# Official Spark image, with Java 17: the same environment on Windows and in the CI
FROM apache/spark:4.2.1-scala2.13-java17-python3-ubuntu
USER root
RUN pip3 install --no-cache-dir pytest==9.2.0
# Same user number as in the Airflow image: both write in the same folders
RUN useradd --uid 50000 --gid 0 --create-home pipeline
USER pipeline
ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.9-src.zip:/app
ENV PYSPARK_PYTHON=python3 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
ENTRYPOINT []
CMD ["python3", "-m", "unify"]
