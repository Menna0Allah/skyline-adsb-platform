package skyline.adsb.realtime.model;

/** One record seen by the parser, for the {@code ingestion} counts. */
public class IngestTick {

    /** {@code live}, {@code replay}, {@code receiver}, or {@code unknown} for invalid records. */
    public String source;

    public boolean dlq;

    public IngestTick() {}

    public IngestTick(String source, boolean dlq) {
        this.source = source;
        this.dlq = dlq;
    }
}
