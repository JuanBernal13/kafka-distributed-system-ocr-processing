package com.distributedocr.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaConfig {

    public static final String JOBS_TOPIC = "ocr.jobs";
    public static final String PAGES_TOPIC = "ocr.pages";
    public static final String DLQ_TOPIC = "ocr.jobs.dlq";

    @Bean
    NewTopic jobsTopic() {
        return TopicBuilder.name(JOBS_TOPIC).partitions(6).replicas(1).build();
    }

    @Bean
    NewTopic pagesTopic() {
        return TopicBuilder.name(PAGES_TOPIC).partitions(6).replicas(1).build();
    }

    @Bean
    NewTopic dlqTopic() {
        return TopicBuilder.name(DLQ_TOPIC).partitions(1).replicas(1).build();
    }
}
