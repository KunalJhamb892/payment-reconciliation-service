package dev.kunaljhamb.reconciliation.domain;

public enum ReconciliationResult {
    /** The payment was applied to the invoice. */
    APPLIED,
    /** This eventId was already applied; the delivery was a duplicate and changed nothing. */
    DUPLICATE
}
