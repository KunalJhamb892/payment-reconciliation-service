package dev.kunaljhamb.reconciliation.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "app")
public record AppProperties(
        Aws aws,
        Queue queue,
        Tables tables,
        Consumer consumer,
        Reconciliation reconciliation) {

    public record Aws(String endpoint, String region, String accessKey, String secretKey, boolean createResources) {
    }

    public record Queue(String name, String dlqName, int maxReceiveCount, int visibilityTimeoutSeconds) {
    }

    public record Tables(String invoices, String processedEvents) {
    }

    public record Consumer(int concurrency, int waitSeconds) {
    }

    public record Reconciliation(int maxVersionRetries, double failureRate) {
    }
}
