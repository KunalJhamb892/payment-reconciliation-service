package dev.kunaljhamb.reconciliation.messaging;

import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import dev.kunaljhamb.reconciliation.config.Infrastructure;
import dev.kunaljhamb.reconciliation.metrics.ReconciliationMetrics;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.QueueAttributeName;

/**
 * Moves every message from the DLQ back to the main queue, for example after the bug or missing data that
 * made them fail has been fixed. Each message is re-sent before it is deleted from the DLQ, so a crash
 * mid-redrive can only produce a duplicate, which the consumer already drops.
 */
@Component
public class DlqRedriver {

    private static final Logger log = LoggerFactory.getLogger(DlqRedriver.class);

    private final SqsClient sqs;
    private final Infrastructure infra;
    private final ReconciliationMetrics metrics;

    public DlqRedriver(SqsClient sqs, Infrastructure infra, ReconciliationMetrics metrics) {
        this.sqs = sqs;
        this.infra = infra;
        this.metrics = metrics;
    }

    public int redriveAll() {
        int moved = 0;
        while (true) {
            List<Message> batch = sqs.receiveMessage(r -> r.queueUrl(infra.dlqUrl())
                    .maxNumberOfMessages(10)
                    .waitTimeSeconds(1)).messages();
            if (batch.isEmpty()) {
                break;
            }
            for (Message message : batch) {
                sqs.sendMessage(r -> r.queueUrl(infra.queueUrl()).messageBody(message.body()));
                sqs.deleteMessage(r -> r.queueUrl(infra.dlqUrl()).receiptHandle(message.receiptHandle()));
                moved++;
            }
        }
        metrics.redriven(moved);
        log.info("Redrove {} messages from the DLQ", moved);
        return moved;
    }

    public int approximateDepth() {
        String count = sqs.getQueueAttributes(r -> r.queueUrl(infra.dlqUrl())
                        .attributeNames(QueueAttributeName.APPROXIMATE_NUMBER_OF_MESSAGES))
                .attributes().get(QueueAttributeName.APPROXIMATE_NUMBER_OF_MESSAGES);
        return count == null ? 0 : Integer.parseInt(count);
    }
}
