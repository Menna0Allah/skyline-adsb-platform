package skyline.adsb.realtime.model;

/**
 * Records per source in one 15 s processing-time window (InfluxDB measurement {@code ingestion}).
 */
public class IngestStat {

    public String source;
    public long windowEnd;
    public long eventsIn;
    public long dlqCount;

    public IngestStat() {}

    @Override
    public String toString() {
        return "IngestStat{"
                + source
                + " @"
                + windowEnd
                + ": in="
                + eventsIn
                + ", dlq="
                + dlqCount
                + '}';
    }
}
