# syntax=docker/dockerfile:1
FROM spark:4.0.1-scala2.13-java17-python3-ubuntu@sha256:a552a335e0aedb44fa28b20ed7e9dc52c2e856faf87fb0409fb57dbf37b45bf7
ADD --chmod=644 --checksum=sha256:2192a0881ed0f5773b5a83a8820d2b0b2069beec203028643a1c338551007f09 https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.0_2.13/1.10.1/iceberg-spark-runtime-4.0_2.13-1.10.1.jar /opt/spark/jars/
