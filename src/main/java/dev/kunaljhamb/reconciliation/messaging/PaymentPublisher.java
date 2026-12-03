package dev.kunaljhamb.reconciliation.messaging;

import org.springframework.stereotype.Component;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import dev.kunaljhamb.reconciliation.config.Infrastructure;
import dev.kunaljhamb.reconciliation.domain.PaymentEvent;
import dev.kunaljhamb.reconciliation.metrics.ReconciliationMetrics;
import software.amazon.awssdk.services.sqs.SqsClient;

@Component
public class PaymentPublisher {

    private final SqsClient sqs;
    private final Infrastructure infra;
    private final ObjectMapper mapper;
    private final ReconciliationMetrics metrics;

    public PaymentPublisher(SqsClient sqs, Infrastructure infra, ObjectMapper mapper, ReconciliationMetrics metrics) {
        this.sqs = sqs;
        this.infra = infra;
        this.mapper = mapper;
        this.metrics = metrics;
    }

    public void publish(PaymentEvent event) {
        String body;
        try {
            body = mapper.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Could not serialise event " + event.eventId(), e);
        }
        sqs.sendMessage(r -> r.queueUrl(infra.queueUrl()).messageBody(body));
        metrics.published();
    }
}
