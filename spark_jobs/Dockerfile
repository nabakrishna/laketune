FROM apache/spark:3.5.9-scala2.12-java17-python3-ubuntu
USER root
ENV ICEBERG_VERSION=1.12.0
ENV SPARK_VERSION=3.5
RUN curl -fsSL --retry 5 --retry-delay 5 --retry-all-errors -o /opt/spark/jars/iceberg-spark-runtime-${SPARK_VERSION}_2.12-${ICEBERG_VERSION}.jar \
    https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-${SPARK_VERSION}_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-${SPARK_VERSION}_2.12-${ICEBERG_VERSION}.jar
RUN curl -fsSL --retry 5 --retry-delay 5 --retry-all-errors -o /opt/spark/jars/iceberg-aws-bundle-${ICEBERG_VERSION}.jar \
    https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar
RUN python3 -m pip install --no-cache-dir "psycopg[binary]>=3.1"
COPY iceberg_maintenance.py /opt/spark_jobs/iceberg_maintenance.py
USER spark
ENTRYPOINT ["/opt/spark/bin/spark-submit", "--master", "local[2]", "--conf", "spark.driver.memory=1536m", "--jars", "/opt/spark/jars/iceberg-spark-runtime-3.5_2.12-1.12.0.jar,/opt/spark/jars/iceberg-aws-bundle-1.12.0.jar", "/opt/spark_jobs/iceberg_maintenance.py"]
