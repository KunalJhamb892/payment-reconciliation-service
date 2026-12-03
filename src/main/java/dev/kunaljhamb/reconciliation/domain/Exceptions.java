package dev.kunaljhamb.reconciliation.domain;

public final class Exceptions {

    private Exceptions() {
    }

    public static class InvoiceNotFoundException extends RuntimeException {
        public InvoiceNotFoundException(String invoiceId) {
            super("Invoice not found: " + invoiceId);
        }
    }

    public static class InvoiceAlreadyExistsException extends RuntimeException {
        public InvoiceAlreadyExistsException(String invoiceId) {
            super("Invoice already exists: " + invoiceId);
        }
    }

    public static class CurrencyMismatchException extends RuntimeException {
        public CurrencyMismatchException(String invoiceId, String expected, String actual) {
            super("Invoice " + invoiceId + " is in " + expected + " but the payment is in " + actual);
        }
    }

    /** Thrown when other consumers kept winning the race for the same invoice. SQS will redeliver. */
    public static class ConcurrentUpdateException extends RuntimeException {
        public ConcurrentUpdateException(String invoiceId, int attempts) {
            super("Gave up on invoice " + invoiceId + " after " + attempts + " version conflicts");
        }
    }

    /** Failure injected on purpose (app.reconciliation.failure-rate) to demo retries and the DLQ. */
    public static class SimulatedFailureException extends RuntimeException {
        public SimulatedFailureException(String eventId) {
            super("Simulated downstream failure for event " + eventId);
        }
    }
}
