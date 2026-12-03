package dev.kunaljhamb.reconciliation.domain;

public enum InvoiceStatus {
    OPEN,
    PARTIALLY_PAID,
    PAID,
    OVERPAID;

    public static InvoiceStatus of(long amountDue, long amountPaid) {
        if (amountPaid == 0) {
            return OPEN;
        }
        if (amountPaid < amountDue) {
            return PARTIALLY_PAID;
        }
        return amountPaid == amountDue ? PAID : OVERPAID;
    }
}
