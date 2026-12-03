package dev.kunaljhamb.reconciliation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.stream.IntStream;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.localstack.LocalStackContainer;
import org.testcontainers.utility.DockerImageName;

import dev.kunaljhamb.reconciliation.domain.Invoice;
import dev.kunaljhamb.reconciliation.domain.InvoiceStatus;
import dev.kunaljhamb.reconciliation.domain.PaymentEvent;
import dev.kunaljhamb.reconciliation.messaging.DlqRedriver;
import dev.kunaljhamb.reconciliation.messaging.PaymentPublisher;
import dev.kunaljhamb.reconciliation.metrics.ReconciliationMetrics;
import dev.kunaljhamb.reconciliation.service.InvoiceService;

/**
 * End-to-end tests against real SQS and DynamoDB APIs (LocalStack in Docker): publish to the queue,
 * let the consumer threads pick it up, and assert on what ends up in DynamoDB.
 */
@Testcontainers
@SpringBootTest
class ReconciliationIntegrationTest {

    @Container
    static final LocalStackContainer LOCALSTACK =
            new LocalStackContainer(DockerImageName.parse("localstack/localstack:3.5"))
                    .withServices("sqs", "dynamodb");

    @DynamicPropertySource
    static void awsProperties(DynamicPropertyRegistry registry) {
        registry.add("app.aws.endpoint", () -> LOCALSTACK.getEndpoint().toString());
        registry.add("app.aws.region", LOCALSTACK::getRegion);
        registry.add("app.queue.visibility-timeout-seconds", () -> "1");
        registry.add("app.consumer.wait-seconds", () -> "1");
        registry.add("app.consumer.concurrency", () -> "4");
        registry.add("app.reconciliation.max-version-retries", () -> "20");
        registry.add("app.reconciliation.failure-rate", () -> "0.0");
    }

    private static final Duration TIMEOUT = Duration.ofSeconds(45);

    @Autowired
    InvoiceService invoices;
    @Autowired
    PaymentPublisher publisher;
    @Autowired
    DlqRedriver redriver;
    @Autowired
    ReconciliationMetrics metrics;

    @Test
    void duplicateDeliveriesAreAppliedOnce() {
        String invoiceId = newId("dup");
        invoices.create(invoiceId, "INR", 1000);
        long duplicatesBefore = metrics.duplicatesDropped();

        PaymentEvent event = payment(invoiceId, 300);
        publisher.publish(event);
        publisher.publish(event);
        publisher.publish(event);

        await().atMost(TIMEOUT).untilAsserted(() ->
                assertThat(metrics.duplicatesDropped() - duplicatesBefore).isEqualTo(2));
        Invoice invoice = invoices.get(invoiceId);
        assertThat(invoice.amountPaid()).isEqualTo(300);
        assertThat(invoice.status()).isEqualTo(InvoiceStatus.PARTIALLY_PAID);
        assertThat(invoice.version()).isEqualTo(1);
    }

    @Test
    void concurrentPaymentsToOneInvoiceLoseNoUpdates() {
        String invoiceId = newId("race");
        invoices.create(invoiceId, "INR", 1000);

        // 20 payments of 50 on one invoice, consumed by 4 threads at once: without the version check,
        // two threads reading the same version would overwrite each other's amountPaid.
        IntStream.range(0, 20).parallel().forEach(i -> publisher.publish(payment(invoiceId, 50)));

        await().atMost(TIMEOUT).untilAsserted(() -> {
            Invoice invoice = invoices.get(invoiceId);
            assertThat(invoice.amountPaid()).isEqualTo(1000);
            assertThat(invoice.status()).isEqualTo(InvoiceStatus.PAID);
            assertThat(invoice.version()).isEqualTo(20);
        });
    }

    @Test
    void poisonMessageGoesToDlqAndRedriveRecoversIt() {
        String invoiceId = newId("late");
        // The invoice does not exist yet, so every attempt fails and SQS dead-letters the message.
        publisher.publish(payment(invoiceId, 700));
        await().atMost(TIMEOUT).until(() -> redriver.approximateDepth() >= 1);

        // Fix the cause, then redrive: the same event is now applied.
        invoices.create(invoiceId, "INR", 700);
        assertThat(redriver.redriveAll()).isGreaterThanOrEqualTo(1);

        await().atMost(TIMEOUT).untilAsserted(() -> {
            Invoice invoice = invoices.get(invoiceId);
            assertThat(invoice.amountPaid()).isEqualTo(700);
            assertThat(invoice.status()).isEqualTo(InvoiceStatus.PAID);
        });
    }

    private static PaymentEvent payment(String invoiceId, long amount) {
        return new PaymentEvent(UUID.randomUUID().toString(), invoiceId, amount, "INR", Instant.now());
    }

    private static String newId(String prefix) {
        return prefix + "-" + UUID.randomUUID();
    }
}
