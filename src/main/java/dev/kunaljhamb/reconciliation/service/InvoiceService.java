package dev.kunaljhamb.reconciliation.service;

import org.springframework.stereotype.Service;

import dev.kunaljhamb.reconciliation.domain.Exceptions.InvoiceNotFoundException;
import dev.kunaljhamb.reconciliation.domain.Invoice;
import dev.kunaljhamb.reconciliation.store.InvoiceStore;

@Service
public class InvoiceService {

    private final InvoiceStore store;

    public InvoiceService(InvoiceStore store) {
        this.store = store;
    }

    public Invoice create(String invoiceId, String currency, long amountDue) {
        Invoice invoice = Invoice.create(invoiceId, currency, amountDue);
        store.create(invoice);
        return invoice;
    }

    public Invoice get(String invoiceId) {
        return store.find(invoiceId).orElseThrow(() -> new InvoiceNotFoundException(invoiceId));
    }
}
