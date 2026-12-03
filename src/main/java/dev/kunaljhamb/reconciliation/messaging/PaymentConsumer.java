package dev.kunaljhamb.reconciliation.messaging;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import com.fasterxml.jackson.databind.ObjectMapper;

import dev.kunaljhamb.reconciliation.config.AppProperties;
import dev.kunaljhamb.reconciliation.config.Infrastructure;
import dev.kunaljhamb.reconciliation.domain.PaymentEvent;
import dev.kunaljhamb.reconciliation.metrics.ReconciliationMetrics;
import dev.kunaljhamb.reconciliation.service.ReconciliationService;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.Message;

/**
 * Runs {@code app.consumer.concurrency} worker threads, each long-polling the queue.
 *
 * <p>Delivery contract: a message is deleted only after it was applied or recognised as a duplicate.
 * If processing throws, the message is left alone: SQS makes it visible again after the visibility timeout,
 * and after max-receive-count failed receives the queue's redrive policy moves it to the DLQ.
 * At-least-once delivery plus idempotent processing gives effectively-once results.
 */
@Component
public class PaymentConsumer implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(PaymentConsumer.class);

    private final SqsClient sqs;
    private final Infrastructure infra;
    private final ReconciliationService reconciliation;
    private final ReconciliationMetrics metrics;
    private final ObjectMapper mapper;
    private final int concurrency;
    private final int waitSeconds;

    private volatile boolean running;
    private ExecutorService workers;

    public PaymentConsumer(SqsClient sqs, Infrastructure infra, ReconciliationService reconciliation,
                           ReconciliationMetrics metrics, ObjectMapper mapper, AppProperties props) {
        this.sqs = sqs;
        this.infra = infra;
        this.reconciliation = reconciliation;
        this.metrics = metrics;
        this.mapper = mapper;
        this.concurrency = props.consumer().concurrency();
        this.waitSeconds = props.consumer().waitSeconds();
    }

    @Override
    public void start() {
        running = true;
        AtomicInteger n = new AtomicInteger();
        workers = Executors.newFixedThreadPool(concurrency,
                r -> new Thread(r, "payment-consumer-" + n.incrementAndGet()));
        for (int i = 0; i < concurrency; i++) {
            workers.submit(this::pollLoop);
        }
        log.info("Started {} consumer threads on {}", concurrency, infra.queueUrl());
    }

    private void pollLoop() {
        while (running) {
            try {
                for (Message message : sqs.receiveMessage(r -> r.queueUrl(infra.queueUrl())
                        .maxNumberOfMessages(10)
                        .waitTimeSeconds(waitSeconds)).messages()) {
                    handle(message);
                }
            } catch (Exception e) {
                if (running) {
                    log.warn("Polling failed, backing off: {}", e.getMessage());
                    sleepQuietly(1000);
                }
            }
        }
    }

    private void handle(Message message) {
        try {
            PaymentEvent event = mapper.readValue(message.body(), PaymentEvent.class);
            reconciliation.reconcile(event);
            sqs.deleteMessage(r -> r.queueUrl(infra.queueUrl()).receiptHandle(message.receiptHandle()));
        } catch (Exception e) {
            // Leave the message on the queue: SQS retries it, then dead-letters it.
            metrics.failedAttempt();
            log.warn("Processing failed for message {}: {}", message.messageId(), e.getMessage());
        }
    }

    @Override
    public void stop() {
        running = false;
        if (workers != null) {
            workers.shutdown();
            try {
                if (!workers.awaitTermination(waitSeconds + 5L, TimeUnit.SECONDS)) {
                    workers.shutdownNow();
                }
            } catch (InterruptedException e) {
                workers.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
