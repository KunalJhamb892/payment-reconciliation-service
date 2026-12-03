package dev.kunaljhamb.reconciliation.domain;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class InvoiceTest {

    @Test
    void statusFollowsAmountPaid() {
        assertThat(InvoiceStatus.of(1000, 0)).isEqualTo(InvoiceStatus.OPEN);
        assertThat(InvoiceStatus.of(1000, 400)).isEqualTo(InvoiceStatus.PARTIALLY_PAID);
        assertThat(InvoiceStatus.of(1000, 1000)).isEqualTo(InvoiceStatus.PAID);
        assertThat(InvoiceStatus.of(1000, 1200)).isEqualTo(InvoiceStatus.OVERPAID);
    }

    @Test
    void applyingAPaymentBumpsTheVersion() {
        Invoice invoice = Invoice.create("inv-1", "INR", 1000);

        Invoice paid = invoice.applyPayment(1000);

        assertThat(paid.amountPaid()).isEqualTo(1000);
        assertThat(paid.status()).isEqualTo(InvoiceStatus.PAID);
        assertThat(paid.version()).isEqualTo(invoice.version() + 1);
    }
}
