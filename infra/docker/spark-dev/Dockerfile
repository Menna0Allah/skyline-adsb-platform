# adsb spark-dev image: runs the PySpark unit tests (make test-batch) in Spark local mode.
#
# Built only from images that are already on the machine, so nothing big is downloaded:
#   Spark 4.3.0 + JDK 17   apache/spark:4.3.0-scala2.13-java17-python3-ubuntu (same as spark-client)
#   Python 3.12            /opt/python-3.12 from adsb/hadoop (the interpreter YARN runs the jobs on)
#   + pytest (~1 MB from PyPI)
# PySpark is the distribution's own python/ folder, not a 450 MB pip wheel. Same Spark, same Python
# and same JDK as the jobs on YARN (ADR-0013). The repo is bind-mounted at /app when it runs.
ARG SPARK_IMAGE=apache/spark:4.3.0-scala2.13-java17-python3-ubuntu
ARG PYTHON_IMAGE=adsb/hadoop:3.4.3

FROM ${PYTHON_IMAGE} AS python312

FROM ${SPARK_IMAGE}
USER root
COPY --from=python312 /opt/python-3.12 /opt/python-3.12
RUN /opt/python-3.12/bin/python3 -m pip install --no-cache-dir --disable-pip-version-check \
      pytest==9.2.0

ENV SPARK_HOME=/opt/spark \
    PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.9-src.zip \
    PYSPARK_PYTHON=/opt/python-3.12/bin/python3 \
    PYSPARK_DRIVER_PYTHON=/opt/python-3.12/bin/python3 \
    PYTHONDONTWRITEBYTECODE=1 \
    PATH=/opt/python-3.12/bin:/opt/spark/bin:$PATH \
    TZ=UTC

# Fail the build early if PySpark cannot be imported on Python 3.12.
RUN python3 -c "import sys, pyspark; assert sys.version_info[:2] == (3, 12); print(pyspark.__version__)" \
      | grep -q '^4.3.0'

USER spark
WORKDIR /app
ENTRYPOINT []
CMD ["pytest", "tests/unit/batch"]
