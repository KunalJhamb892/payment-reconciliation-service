package dev.kunaljhamb.reconciliation.config;

import java.net.URI;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.sqs.SqsClient;

/**
 * AWS clients pointed at LocalStack by default. Set APP_AWS_ENDPOINT to run against another endpoint.
 */
@Configuration
public class AwsConfig {

    @Bean
    public SqsClient sqsClient(AppProperties props) {
        return SqsClient.builder()
                .endpointOverride(URI.create(props.aws().endpoint()))
                .region(Region.of(props.aws().region()))
                .credentialsProvider(credentials(props))
                .build();
    }

    @Bean
    public DynamoDbClient dynamoDbClient(AppProperties props) {
        return DynamoDbClient.builder()
                .endpointOverride(URI.create(props.aws().endpoint()))
                .region(Region.of(props.aws().region()))
                .credentialsProvider(credentials(props))
                .build();
    }

    private static StaticCredentialsProvider credentials(AppProperties props) {
        return StaticCredentialsProvider.create(
                AwsBasicCredentials.create(props.aws().accessKey(), props.aws().secretKey()));
    }
}
