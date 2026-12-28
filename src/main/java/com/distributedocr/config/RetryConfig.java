package com.distributedocr.config;

import com.distributedocr.job.JobService;
import com.distributedocr.job.PageTask;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.util.backoff.ExponentialBackOff;

import java.util.UUID;

@Configuration
public class RetryConfig {

    // 1 initial attempt + 3 retries with exponential backoff; then the job is marked FAILED and sent to the DLQ.
    @Bean
    DefaultErrorHandler errorHandler(KafkaTemplate<String, String> kafka, JobService jobs) {
        ExponentialBackOff backOff = new ExponentialBackOffWithMaxRetries(3);
        backOff.setInitialInterval(1_000L);
        backOff.setMultiplier(2.0);
        backOff.setMaxInterval(10_000L);

        ConsumerRecordRecoverer recoverer = (record, ex) -> {
            // ConsumerRecordRecoverer takes a raw ConsumerRecord, so key/value come back as Object.
            String key = record.key() instanceof String s ? s : null;
            String value = record.value() instanceof String s ? s : null;
            if (value != null) {
                try {
                    jobs.fail(jobIdFor(record.topic(), value), ex);
                } catch (IllegalArgumentException ignored) {
                    // Poison message without a parsable job id: nothing to mark, just dead-letter it.
                }
            }
            kafka.send(KafkaConfig.DLQ_TOPIC, key, value);
        };

        return new DefaultErrorHandler(recoverer, backOff);
    }

    private static UUID jobIdFor(String topic, String value) {
        if (KafkaConfig.PAGES_TOPIC.equals(topic)) {
            return PageTask.parse(value).jobId();
        }
        return UUID.fromString(value);
    }
}
