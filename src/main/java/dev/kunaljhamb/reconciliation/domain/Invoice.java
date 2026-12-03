package dev.kunaljhamb.reconciliation.domain;

/**
 * Amounts are in minor units (paise, cents) so no floating-point rounding ever touches money.
 * {@code version} is the optimistic-lock counter: every successful update increments it.
 */
public record Invoice(
        String invoiceId,
        String currency,
        long amountDue,
        long amountPaid,
        InvoiceStatus status,
        long version) {

    public static Invoice create(String invoiceId, String currency, long amountDue) {
        return new Invoice(invoiceId, currency, amountDue, 0, InvoiceStatus.OPEN, 0);
    }

    public Invoice applyPayment(long amount) {
        long paid = amountPaid + amount;
        return new Invoice(invoiceId, currency, amountDue, paid, InvoiceStatus.of(amountDue, paid), version + 1);
    }
}
