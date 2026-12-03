package dev.kunaljhamb.reconciliation.api;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;

public final class Requests {

    private Requests() {
    }

    public record CreateInvoiceRequest(
            @NotBlank String invoiceId,
            @NotBlank @Pattern(regexp = "[A-Z]{3}") String currency,
            @Positive long amountDue) {
    }

    /** eventId is optional; send the same eventId twice to see the duplicate dropped. */
    public record PaymentRequest(
            String eventId,
            @NotBlank String invoiceId,
            @Positive long amount,
            @NotBlank @Pattern(regexp = "[A-Z]{3}") String currency) {
    }
}
