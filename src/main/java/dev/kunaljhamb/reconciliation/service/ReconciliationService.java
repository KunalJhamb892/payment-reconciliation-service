package dev.kunaljhamb.reconciliation.service;

import java.util.concurrent.ThreadLocalRandom;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import dev.kunaljhamb.reconciliation.config.AppProperties;
import dev.kunaljhamb.reconciliation.domain.Exceptions.ConcurrentUpdateException;
import dev.kunaljhamb.reconciliation.domain.Exceptions.CurrencyMismatchException;
import dev.kunaljhamb.reconciliation.domain.Exceptions.InvoiceNotFoundException;
import dev.kunaljhamb.reconciliation.domain.Exceptions.SimulatedFailureException;
import dev.kunaljhamb.reconciliation.domain.Invoice;
import dev.kunaljhamb.reconciliation.domain.PaymentEvent;
import dev.kunaljhamb.reconciliation.domain.ReconciliationResult;
import dev.kunaljhamb.reconciliation.metrics.ReconciliationMetrics;
import dev.kunaljhamb.reconciliation.store.InvoiceStore;

/**
 * Applies one payment event to its invoice. Safe to call many times with the same event and from many
 * threads at once: duplicates are dropped and lost updates are prevented by the store's conditional transaction.
 *
 * <p>Any exception thrown here leaves the SQS message undeleted, so SQS redelivers it after the visibility
 * timeout and moves it to the DLQ after max-receive-count attempts.
 */
@Service
public class ReconciliationService {

    private static final Logger log = LoggerFactory.getLogger(ReconciliationService.class);

    private final InvoiceStore store;
    private final ReconciliationMetrics metrics;
    private final int maxVersionRetries;
    private final double failureRate;

    public ReconciliationService(InvoiceStore store, ReconciliationMetrics metrics, AppProperties props) {
        this.store = store;
        this.metrics = metrics;
        this.maxVersionRetries = props.reconciliation().maxVersionRetries();
        this.failureRate = props.reconciliation().failureRate();
    }

    public ReconciliationResult reconcile(PaymentEvent event) {
        if (failureRate > 0 && ThreadLocalRandom.current().nextDouble() < failureRate) {
            throw new SimulatedFailureException(event.eventId());
        }

        for (int attempt = 1; attempt <= maxVersionRetries; attempt++) {
            Invoice current = store.find(event.invoiceId())
                    .orElseThrow(() -> new InvoiceNotFoundException(event.invoiceId()));
            if (!current.currency().equals(event.currency())) {
                throw new CurrencyMismatchException(current.invoiceId(), current.currency(), event.currency());
            }

            Invoice updated = current.applyPayment(event.amount());
            switch (store.applyPayment(current, updated, event)) {
                case APPLIED -> {
                    metrics.applied();
                    log.info("Applied {} to {}: paid {}/{} ({})", event.eventId(), event.invoiceId(),
                            updated.amountPaid(), updated.amountDue(), updated.status());
                    return ReconciliationResult.APPLIED;
                }
                case DUPLICATE -> {
                    metrics.duplicateDropped();
                    log.info("Dropped duplicate event {}", event.eventId());
                    return ReconciliationResult.DUPLICATE;
                }
                case VERSION_CONFLICT -> {
                    // Another consumer updated this invoice between our read and our write. Re-read and retry.
                    metrics.versionConflict();
                    log.debug("Version conflict on {} (attempt {}), retrying", event.invoiceId(), attempt);
                    backOff(attempt);
                }
            }
        }
        throw new ConcurrentUpdateException(event.invoiceId(), maxVersionRetries);
    }

    /** Short randomised pause so competing consumers stop colliding on the same invoice in lockstep. */
    private static void backOff(int attempt) {
        long maxMillis = Math.min(200, 10L * attempt);
        try {
            Thread.sleep(ThreadLocalRandom.current().nextLong(1, maxMillis + 1));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
