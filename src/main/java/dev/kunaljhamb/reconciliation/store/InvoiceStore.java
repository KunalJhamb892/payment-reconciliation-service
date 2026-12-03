package dev.kunaljhamb.reconciliation.store;

import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.springframework.stereotype.Repository;

import dev.kunaljhamb.reconciliation.config.AppProperties;
import dev.kunaljhamb.reconciliation.domain.Exceptions.InvoiceAlreadyExistsException;
import dev.kunaljhamb.reconciliation.domain.Invoice;
import dev.kunaljhamb.reconciliation.domain.InvoiceStatus;
import dev.kunaljhamb.reconciliation.domain.PaymentEvent;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.CancellationReason;
import software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException;
import software.amazon.awssdk.services.dynamodb.model.Put;
import software.amazon.awssdk.services.dynamodb.model.TransactWriteItem;
import software.amazon.awssdk.services.dynamodb.model.TransactionCanceledException;
import software.amazon.awssdk.services.dynamodb.model.Update;

/**
 * DynamoDB access for invoices and the processed-events ledger.
 *
 * <p>The core of the service is {@link #applyPayment}: one DynamoDB transaction that
 * <ol>
 *   <li>records the eventId in the processed-events table, only if it is not there yet (idempotency), and</li>
 *   <li>updates the invoice, only if its version is still the one we read (optimistic locking).</li>
 * </ol>
 * Both writes succeed together or neither happens, so a payment can never be recorded without being applied,
 * or applied twice.
 */
@Repository
public class InvoiceStore {

    private static final String CONDITIONAL_CHECK_FAILED = "ConditionalCheckFailed";
    private static final String TRANSACTION_CONFLICT = "TransactionConflict";

    public enum WriteOutcome { APPLIED, DUPLICATE, VERSION_CONFLICT }

    private final DynamoDbClient dynamo;
    private final String invoicesTable;
    private final String processedTable;

    public InvoiceStore(DynamoDbClient dynamo, AppProperties props) {
        this.dynamo = dynamo;
        this.invoicesTable = props.tables().invoices();
        this.processedTable = props.tables().processedEvents();
    }

    public void create(Invoice invoice) {
        try {
            dynamo.putItem(r -> r.tableName(invoicesTable)
                    .item(toItem(invoice))
                    .conditionExpression("attribute_not_exists(invoiceId)"));
        } catch (ConditionalCheckFailedException e) {
            throw new InvoiceAlreadyExistsException(invoice.invoiceId());
        }
    }

    public Optional<Invoice> find(String invoiceId) {
        // Strongly consistent read: the version we read must be the latest, or every write would conflict.
        Map<String, AttributeValue> item = dynamo.getItem(r -> r.tableName(invoicesTable)
                .key(Map.of("invoiceId", AttributeValue.fromS(invoiceId)))
                .consistentRead(true)).item();
        return item == null || item.isEmpty() ? Optional.empty() : Optional.of(fromItem(item));
    }

    public WriteOutcome applyPayment(Invoice current, Invoice updated, PaymentEvent event) {
        Put recordEvent = Put.builder()
                .tableName(processedTable)
                .item(Map.of(
                        "eventId", AttributeValue.fromS(event.eventId()),
                        "invoiceId", AttributeValue.fromS(event.invoiceId()),
                        "amount", AttributeValue.fromN(Long.toString(event.amount())),
                        "processedAt", AttributeValue.fromS(Instant.now().toString())))
                .conditionExpression("attribute_not_exists(eventId)")
                .build();

        Update updateInvoice = Update.builder()
                .tableName(invoicesTable)
                .key(Map.of("invoiceId", AttributeValue.fromS(current.invoiceId())))
                .updateExpression("SET #paid = :paid, #status = :status, #version = :next")
                .conditionExpression("#version = :expected")
                .expressionAttributeNames(Map.of(
                        "#paid", "amountPaid",
                        "#status", "status",
                        "#version", "version"))
                .expressionAttributeValues(Map.of(
                        ":paid", AttributeValue.fromN(Long.toString(updated.amountPaid())),
                        ":status", AttributeValue.fromS(updated.status().name()),
                        ":next", AttributeValue.fromN(Long.toString(updated.version())),
                        ":expected", AttributeValue.fromN(Long.toString(current.version()))))
                .build();

        try {
            dynamo.transactWriteItems(r -> r.transactItems(
                    TransactWriteItem.builder().put(recordEvent).build(),
                    TransactWriteItem.builder().update(updateInvoice).build()));
            return WriteOutcome.APPLIED;
        } catch (TransactionCanceledException e) {
            // Cancellation reasons come back in the same order as the transaction items.
            List<CancellationReason> reasons = e.cancellationReasons();
            if (failedCondition(reasons, 0)) {
                return WriteOutcome.DUPLICATE;
            }
            if (failedCondition(reasons, 1) || hasTransactionConflict(reasons)) {
                // Either our version check failed, or another transaction was writing this invoice at the
                // same moment. Both mean "someone else got there first": re-read and retry.
                return WriteOutcome.VERSION_CONFLICT;
            }
            throw e;
        }
    }

    private static boolean failedCondition(List<CancellationReason> reasons, int index) {
        return reasons != null && reasons.size() > index
                && CONDITIONAL_CHECK_FAILED.equals(reasons.get(index).code());
    }

    private static boolean hasTransactionConflict(List<CancellationReason> reasons) {
        return reasons != null && reasons.stream().anyMatch(r -> TRANSACTION_CONFLICT.equals(r.code()));
    }

    private static Map<String, AttributeValue> toItem(Invoice invoice) {
        Map<String, AttributeValue> item = new HashMap<>();
        item.put("invoiceId", AttributeValue.fromS(invoice.invoiceId()));
        item.put("currency", AttributeValue.fromS(invoice.currency()));
        item.put("amountDue", AttributeValue.fromN(Long.toString(invoice.amountDue())));
        item.put("amountPaid", AttributeValue.fromN(Long.toString(invoice.amountPaid())));
        item.put("status", AttributeValue.fromS(invoice.status().name()));
        item.put("version", AttributeValue.fromN(Long.toString(invoice.version())));
        return item;
    }

    private static Invoice fromItem(Map<String, AttributeValue> item) {
        return new Invoice(
                item.get("invoiceId").s(),
                item.get("currency").s(),
                Long.parseLong(item.get("amountDue").n()),
                Long.parseLong(item.get("amountPaid").n()),
                InvoiceStatus.valueOf(item.get("status").s()),
                Long.parseLong(item.get("version").n()));
    }
}
