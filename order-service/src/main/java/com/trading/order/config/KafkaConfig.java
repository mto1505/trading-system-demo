package com.trading.order.config;

import com.trading.common.model.EnrichedMarketData;
import com.trading.common.model.ExecutionReport;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.CooperativeStickyAssignor;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.*;
import org.springframework.kafka.support.serializer.JsonDeserializer;

import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

@Configuration
public class KafkaConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    // ============ CONSUMER stock.enriched (local read model) ============
    @Bean
    public ConsumerFactory<String, EnrichedMarketData> enrichedConsumerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        // Each replica needs every symbol for its local price cache and connected SSE clients.
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "order-service-prices-" + UUID.randomUUID());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        props.put(JsonDeserializer.VALUE_DEFAULT_TYPE, EnrichedMarketData.class);
        props.put(JsonDeserializer.TRUSTED_PACKAGES, "com.trading.*");
        props.put(JsonDeserializer.USE_TYPE_INFO_HEADERS, false);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        props.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG,
                CooperativeStickyAssignor.class.getName());
        return new DefaultKafkaConsumerFactory<>(props);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, EnrichedMarketData> enrichedListenerFactory() {
        var factory = new ConcurrentKafkaListenerContainerFactory<String, EnrichedMarketData>();
        factory.setConsumerFactory(enrichedConsumerFactory());
        factory.setConcurrency(3);
        factory.getContainerProperties().setAckMode(org.springframework.kafka.listener.ContainerProperties.AckMode.MANUAL);
        factory.getContainerProperties().setObservationEnabled(true);
        return factory;
    }

    // ============ PRODUCER cho OutboxRelay ============
    // Payload đã là JSON string (serialize lúc ghi outbox) -> StringSerializer.
    // Lệnh không được mất/trùng do producer retry: acks=all + idempotence.
    @Bean
    public KafkaTemplate<String, String> outboxKafkaTemplate() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        // Broker không với tới được: send() CHẶN ở bước lấy metadata tới max.block.ms (mặc định
        // 60s) TRƯỚC khi trả future - `.get(5s)` của OutboxRelay không giới hạn được đoạn này.
        // Trong lúc đó relay giữ khoá các dòng outbox + 1 connection DB. 2s -> mỗi vòng relay
        // giữ khoá tối đa ~2s + 5s, dưới lock_timeout 10s của huỷ lệnh (order-service).
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 2000);
        var factory = new DefaultKafkaProducerFactory<String, String>(props);
        // reset() khi relay gửi lỗi -> close(0): bỏ ngay record còn trong bộ đệm thay vì
        // chờ flush (mặc định 30s) - xem OutboxRelay.
        factory.setPhysicalCloseTimeout(0);
        var template = new KafkaTemplate<>(factory);
        template.setObservationEnabled(true);
        return template;
    }

    // ============ CONSUMER stock.executions (reply leg cua saga) ============
    @Bean
    public ConsumerFactory<String, ExecutionReport> executionConsumerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "order-service-exec-group");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        props.put(JsonDeserializer.VALUE_DEFAULT_TYPE, ExecutionReport.class);
        props.put(JsonDeserializer.TRUSTED_PACKAGES, "com.trading.*");
        props.put(JsonDeserializer.USE_TYPE_INFO_HEADERS, false);
        // KHAC voi enriched (latest): ket qua khop lenh KHONG duoc bo sot -> earliest
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG,
                CooperativeStickyAssignor.class.getName());
        return new DefaultKafkaConsumerFactory<>(props);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, ExecutionReport> executionListenerFactory() {
        var factory = new ConcurrentKafkaListenerContainerFactory<String, ExecutionReport>();
        factory.setConsumerFactory(executionConsumerFactory());
        factory.setConcurrency(3);
        factory.getContainerProperties().setObservationEnabled(true);
        return factory;
    }

    @Bean
    public NewTopic executionsTopic() {
        return TopicBuilder.name("stock.executions").partitions(12).replicas(1).build();
    }

    @Bean
    public NewTopic ordersTopic() {
        return TopicBuilder.name("stock.orders").partitions(12).replicas(1).build();
    }
}
