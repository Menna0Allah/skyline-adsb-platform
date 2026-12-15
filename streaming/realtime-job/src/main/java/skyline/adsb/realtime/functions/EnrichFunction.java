package skyline.adsb.realtime.functions;

import java.nio.file.Path;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import skyline.adsb.common.enrich.Enricher;
import skyline.adsb.common.enrich.ReferenceData;
import skyline.adsb.common.model.EnrichedEvent;
import skyline.adsb.common.model.PositionEvent;

/**
 * Step 5 of ARCHITECTURE §3.3. Each parallel instance loads the reference data once in {@code
 * open()} from {@code referenceDataDir} (on YARN: the folder shipped with the job, task 3.6).
 */
public class EnrichFunction extends RichMapFunction<PositionEvent, EnrichedEvent> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(EnrichFunction.class);

    private final String referenceDataDir;
    private final double airportRadiusKm;

    private transient Enricher enricher;

    public EnrichFunction(String referenceDataDir, double airportRadiusKm) {
        this.referenceDataDir = referenceDataDir;
        this.airportRadiusKm = airportRadiusKm;
    }

    @Override
    public void open(OpenContext ctx) throws Exception {
        long start = System.currentTimeMillis();
        ReferenceData ref = ReferenceData.load(Path.of(referenceDataDir));
        enricher = new Enricher(ref, airportRadiusKm);
        LOG.info(
                "Reference data loaded from {} in {} ms: {} countries, {} airports, {} airlines",
                Path.of(referenceDataDir).toAbsolutePath(),
                System.currentTimeMillis() - start,
                ref.countries().size(),
                ref.airports().size(),
                ref.airlines().size());
    }

    @Override
    public EnrichedEvent map(PositionEvent e) {
        return enricher.enrich(e);
    }
}
