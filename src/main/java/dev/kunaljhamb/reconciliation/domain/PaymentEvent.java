package dev.kunaljhamb.reconciliation.domain;

import java.time.Instant;

/**
 * A payment as it travels through SQS. {@code eventId} is the idempotency key: the same eventId is applied
 * to an invoice at most once, however many times SQS delivers it.
 */
public record PaymentEvent(
        String eventId,
        String invoiceId,
        long amount,
        String currency,
        Instant occurredAt) {
}
