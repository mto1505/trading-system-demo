package com.trading.matching.config;

import com.trading.common.model.OrderResult;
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
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.kafka.support.serializer.JsonDeserializer;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class KafkaConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Bean
    public ConsumerFactory<String, OrderResult> orderConsumerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "matching-engine-group");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        props.put(JsonDeserializer.VALUE_DEFAULT_TYPE, OrderResult.class);
        props.put(JsonDeserializer.TRUSTED_PACKAGES, "com.trading.*");
        props.put(JsonDeserializer.USE_TYPE_INFO_HEADERS, false);
        // KHÁC với cache enriched (latest): LỆNH không được bỏ sót -> earliest
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG,
                CooperativeStickyAssignor.class.getName());
        return new DefaultKafkaConsumerFactory<>(props);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, OrderResult> orderListenerFactory() {
        var factory = new ConcurrentKafkaListenerContainerFactory<String, OrderResult>();
        factory.setConsumerFactory(orderConsumerFactory());
        factory.setConcurrency(3);
        factory.getContainerProperties().setObservationEnabled(true);
        return factory;
    }

    // ============ PRODUCER cho OutboxRelay (execution report) ============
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

    @Bean
    public NewTopic executionsTopic() {
        return TopicBuilder.name("stock.executions").partitions(12).replicas(1).build();
    }
}
