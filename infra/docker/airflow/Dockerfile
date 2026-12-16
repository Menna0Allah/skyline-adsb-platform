# adsb Airflow image: api-server, scheduler (LocalExecutor) and dag-processor of the batch profile.
#
#   Base     apache/airflow:3.4.1-python3.12 (official; already contains the Slack provider 9.11.1)
#   + Spark 4.3.0 distribution at /opt/spark, copied from the official Spark image: SparkSubmitOperator
#            runs `spark-submit`, which submits in YARN cluster mode (ADR-0013). No PySpark runs here.
#   + JDK 17 at /opt/jdk-17, copied from Temurin, for spark-submit.
#   + Providers apache-spark 6.4.0 and apache-hive 10.0.0 (HiveServer2Hook for partition registration),
#            installed with Airflow's own constraints file so every dependency matches Airflow 3.4.1.
#
# Versions are pinned here and in docs/VERSIONS.md; change both together.
ARG AIRFLOW_IMAGE=apache/airflow:3.4.1-python3.12
ARG SPARK_IMAGE=apache/spark:4.3.0-scala2.13-java17-python3-ubuntu
ARG JDK17_IMAGE=eclipse-temurin:17.0.21.1_2-jdk

FROM ${SPARK_IMAGE} AS spark
FROM ${JDK17_IMAGE} AS jdk17

FROM ${AIRFLOW_IMAGE}

ARG AIRFLOW_VERSION=3.4.1
ARG PYTHON_VERSION=3.12
ARG SPARK_PROVIDER_VERSION=6.4.0
ARG HIVE_PROVIDER_VERSION=10.0.0

USER root
COPY --from=spark /opt/spark /opt/spark
COPY --from=jdk17 /opt/java/openjdk /opt/jdk-17
# Rendered Hadoop client config (infra/scripts/client-entrypoint.sh); airflow is uid 50000, gid 0.
RUN mkdir -p /opt/adsb/hadoop-conf && chown airflow:0 /opt/adsb/hadoop-conf
COPY --chmod=755 entrypoint.sh /opt/adsb/airflow-entrypoint.sh

USER airflow
RUN pip install --no-cache-dir \
      "apache-airflow==${AIRFLOW_VERSION}" \
      "apache-airflow-providers-apache-spark==${SPARK_PROVIDER_VERSION}" \
      "apache-airflow-providers-apache-hive==${HIVE_PROVIDER_VERSION}" \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

ENV JAVA_HOME=/opt/jdk-17 \
    SPARK_HOME=/opt/spark \
    HADOOP_CONF_DIR=/opt/adsb/hadoop-conf \
    YARN_CONF_DIR=/opt/adsb/hadoop-conf \
    PATH=/opt/spark/bin:$PATH \
    TZ=UTC

# Fail the build early if spark-submit or a provider cannot load.
RUN spark-submit --version 2>&1 | grep -q 'version 4.3.0' \
 && python -c "import airflow.providers.apache.spark, airflow.providers.apache.hive.hooks.hive, airflow.providers.slack" \
 && airflow version

ENTRYPOINT ["/usr/bin/dumb-init", "--", "/opt/adsb/airflow-entrypoint.sh"]
CMD []
