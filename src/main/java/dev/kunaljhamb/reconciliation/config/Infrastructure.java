package dev.kunaljhamb.reconciliation.config;

import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeDefinition;
import software.amazon.awssdk.services.dynamodb.model.BillingMode;
import software.amazon.awssdk.services.dynamodb.model.KeySchemaElement;
import software.amazon.awssdk.services.dynamodb.model.KeyType;
import software.amazon.awssdk.services.dynamodb.model.ResourceNotFoundException;
import software.amazon.awssdk.services.dynamodb.model.ScalarAttributeType;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.QueueAttributeName;

/**
 * Creates the queues and tables on startup (when app.aws.create-resources is true) and exposes the queue URLs.
 * The main queue gets a redrive policy, so SQS itself moves a message to the DLQ after max-receive-count failures.
 */
@Component
public class Infrastructure {

    private static final Logger log = LoggerFactory.getLogger(Infrastructure.class);

    private final String queueUrl;
    private final String dlqUrl;

    public Infrastructure(SqsClient sqs, DynamoDbClient dynamo, AppProperties props) {
        AppProperties.Queue q = props.queue();
        if (props.aws().createResources()) {
            this.dlqUrl = sqs.createQueue(r -> r.queueName(q.dlqName())).queueUrl();
            String dlqArn = sqs.getQueueAttributes(r -> r.queueUrl(dlqUrl)
                            .attributeNames(QueueAttributeName.QUEUE_ARN))
                    .attributes().get(QueueAttributeName.QUEUE_ARN);
            String redrivePolicy = "{\"deadLetterTargetArn\":\"" + dlqArn + "\",\"maxReceiveCount\":"
                    + q.maxReceiveCount() + "}";
            this.queueUrl = sqs.createQueue(r -> r.queueName(q.name()).attributes(Map.of(
                    QueueAttributeName.REDRIVE_POLICY, redrivePolicy,
                    QueueAttributeName.VISIBILITY_TIMEOUT, String.valueOf(q.visibilityTimeoutSeconds()))))
                    .queueUrl();

            createTableIfMissing(dynamo, props.tables().invoices(), "invoiceId");
            createTableIfMissing(dynamo, props.tables().processedEvents(), "eventId");
            log.info("Infrastructure ready: queue={} dlq={}", queueUrl, dlqUrl);
        } else {
            this.queueUrl = sqs.getQueueUrl(r -> r.queueName(q.name())).queueUrl();
            this.dlqUrl = sqs.getQueueUrl(r -> r.queueName(q.dlqName())).queueUrl();
        }
    }

    private static void createTableIfMissing(DynamoDbClient dynamo, String table, String hashKey) {
        try {
            dynamo.describeTable(r -> r.tableName(table));
            return;
        } catch (ResourceNotFoundException notFound) {
            // fall through and create it
        }
        dynamo.createTable(r -> r.tableName(table)
                .billingMode(BillingMode.PAY_PER_REQUEST)
                .keySchema(KeySchemaElement.builder().attributeName(hashKey).keyType(KeyType.HASH).build())
                .attributeDefinitions(AttributeDefinition.builder()
                        .attributeName(hashKey).attributeType(ScalarAttributeType.S).build()));
        dynamo.waiter().waitUntilTableExists(r -> r.tableName(table));
        log.info("Created table {}", table);
    }

    public String queueUrl() {
        return queueUrl;
    }

    public String dlqUrl() {
        return dlqUrl;
    }
}
