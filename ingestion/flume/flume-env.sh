# Sourced by bin/flume-ng (after its default JAVA_OPTS="-Xmx20m"), so this is the place to
# set the JVM options. Values come from the container environment (infra/docker-compose.yml).
JAVA_OPTS="-Xms${FLUME_HEAP:-256m} -Xmx${FLUME_HEAP:-256m} -Duser.timezone=UTC"
# HTTP JSON metrics at :${FLUME_MONITORING_PORT}/metrics (healthcheck now, Prometheus in Phase 7)
JAVA_OPTS="$JAVA_OPTS -Dflume.monitoring.type=http -Dflume.monitoring.port=${FLUME_MONITORING_PORT:-34545}"
