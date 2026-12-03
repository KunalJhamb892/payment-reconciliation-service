package dev.kunaljhamb.reconciliation.metrics;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import org.springframework.stereotype.Component;

/** In-memory counters, served at GET /stats so the demo shows what the pipeline did. */
@Component
public class ReconciliationMetrics {

    private final AtomicLong published = new AtomicLong();
    private final AtomicLong applied = new AtomicLong();
    private final AtomicLong duplicatesDropped = new AtomicLong();
    private final AtomicLong versionConflicts = new AtomicLong();
    private final AtomicLong failedAttempts = new AtomicLong();
    private final AtomicLong redriven = new AtomicLong();

    public void published() {
        published.incrementAndGet();
    }

    public void applied() {
        applied.incrementAndGet();
    }

    public void duplicateDropped() {
        duplicatesDropped.incrementAndGet();
    }

    public void versionConflict() {
        versionConflicts.incrementAndGet();
    }

    public void failedAttempt() {
        failedAttempts.incrementAndGet();
    }

    public void redriven(long count) {
        redriven.addAndGet(count);
    }

    public long duplicatesDropped() {
        return duplicatesDropped.get();
    }

    public Map<String, Long> snapshot() {
        Map<String, Long> stats = new LinkedHashMap<>();
        stats.put("published", published.get());
        stats.put("applied", applied.get());
        stats.put("duplicatesDropped", duplicatesDropped.get());
        stats.put("versionConflicts", versionConflicts.get());
        stats.put("failedAttempts", failedAttempts.get());
        stats.put("redriven", redriven.get());
        return stats;
    }
}
