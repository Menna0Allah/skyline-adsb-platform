/**
 * Custom Flink sinks (Sink V2 API).
 *
 * <ul>
 *   <li>InfluxDB sink: batched, retried writes with {@code influxdb-client-java} (task 3.4).
 *   <li>HBase sink: {@code BufferedMutator}, flush on checkpoint (Phase 4, task 4.3).
 * </ul>
 */
package skyline.adsb.sinks;
