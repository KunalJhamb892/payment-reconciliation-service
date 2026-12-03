package dev.kunaljhamb.reconciliation.api;

import java.net.URI;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

import dev.kunaljhamb.reconciliation.api.Requests.CreateInvoiceRequest;
import dev.kunaljhamb.reconciliation.api.Requests.PaymentRequest;
import dev.kunaljhamb.reconciliation.domain.Invoice;
import dev.kunaljhamb.reconciliation.domain.PaymentEvent;
import dev.kunaljhamb.reconciliation.messaging.DlqRedriver;
import dev.kunaljhamb.reconciliation.messaging.PaymentPublisher;
import dev.kunaljhamb.reconciliation.metrics.ReconciliationMetrics;
import dev.kunaljhamb.reconciliation.service.InvoiceService;
import jakarta.validation.Valid;

@RestController
public class ReconciliationController {

    private final InvoiceService invoices;
    private final PaymentPublisher publisher;
    private final DlqRedriver redriver;
    private final ReconciliationMetrics metrics;

    public ReconciliationController(InvoiceService invoices, PaymentPublisher publisher,
                                    DlqRedriver redriver, ReconciliationMetrics metrics) {
        this.invoices = invoices;
        this.publisher = publisher;
        this.redriver = redriver;
        this.metrics = metrics;
    }

    @PostMapping("/invoices")
    public ResponseEntity<Invoice> createInvoice(@Valid @RequestBody CreateInvoiceRequest request) {
        Invoice invoice = invoices.create(request.invoiceId(), request.currency(), request.amountDue());
        return ResponseEntity.created(URI.create("/invoices/" + invoice.invoiceId())).body(invoice);
    }

    @GetMapping("/invoices/{invoiceId}")
    public Invoice getInvoice(@PathVariable String invoiceId) {
        return invoices.get(invoiceId);
    }

    /** Accepts the payment and queues it. Reconciliation happens asynchronously in the consumer. */
    @PostMapping("/payments")
    public ResponseEntity<PaymentEvent> submitPayment(@Valid @RequestBody PaymentRequest request) {
        String eventId = request.eventId() == null || request.eventId().isBlank()
                ? UUID.randomUUID().toString()
                : request.eventId();
        PaymentEvent event = new PaymentEvent(eventId, request.invoiceId(), request.amount(),
                request.currency(), Instant.now());
        publisher.publish(event);
        return ResponseEntity.accepted().body(event);
    }

    @PostMapping("/admin/dlq/redrive")
    public Map<String, Integer> redrive() {
        return Map.of("redriven", redriver.redriveAll());
    }

    @GetMapping("/stats")
    public Map<String, Object> stats() {
        Map<String, Object> stats = new LinkedHashMap<>(metrics.snapshot());
        stats.put("dlqDepth", redriver.approximateDepth());
        return stats;
    }
}
