FROM apache/spark:3.5.4-python3

USER root

# Install exact Hadoop-AWS, AWS SDK Bundle, and Delta Lake 3.3.0 JARs for Spark 3.5.4 (Scala 2.12 / Hadoop 3.3.4)
RUN curl -fsSL -o /opt/spark/jars/hadoop-aws-3.3.4.jar \
        https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar && \
    curl -fsSL -o /opt/spark/jars/aws-java-sdk-bundle-1.12.262.jar \
        https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar && \
    curl -fsSL -o /opt/spark/jars/delta-spark_2.12-3.3.0.jar \
        https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/3.3.0/delta-spark_2.12-3.3.0.jar && \
    curl -fsSL -o /opt/spark/jars/delta-storage-3.3.0.jar \
        https://repo1.maven.org/maven2/io/delta/delta-storage/3.3.0/delta-storage-3.3.0.jar && \
    pip3 install --no-cache-dir importlib-metadata && \
    pip3 install --no-cache-dir --no-deps delta-spark==3.3.0

WORKDIR /opt/commercepulse
USER spark
