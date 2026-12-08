package com.trading.pricing;

import com.trading.common.avro.TickEventAvro;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.web.client.RestTemplate;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * INTEGRATION TEST với Testcontainers: Kafka THẬT + Postgres THẬT trong Docker,
 * không mock. Verify luồng: produce tick Avro -> consumer tính risk -> REST trả enriched.
 *
 * Schema Registry: dùng MockSchemaRegistry (url "mock://scope") - producer test
 * và consumer app cùng JVM chia sẻ cùng registry in-memory, không cần container SR.
 *
 * Yêu cầu: máy chạy test phải có Docker (local dev, CI runner đều có).
 */
@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class TickToMarketDataIT {

    @Container
    static KafkaContainer kafka = new KafkaContainer(
            DockerImageName.parse("confluentinc/cp-kafka:7.6.0"));

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("trading").withUsername("trading").withPassword("trading123");

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        registry.add("schema.registry.url", () -> "mock://pricing-it");
        registry.add("security.dlt-replay-api-key", () -> "test-replay-key");
    }

    @TestConfiguration(proxyBeanMethods = false)
    static class Topics {
        @Bean
        NewTopic ticksTopic() {
            return TopicBuilder.name("stock.ticks").partitions(3).replicas(1).build();
        }
    }

    @Autowired
    KafkaListenerEndpointRegistry listeners;

    @LocalServerPort
    int port;

    @Test
    void tickStreamProducesEnrichedMarketData() {
        awaitListenerAssignment();
        // Bơm 50 tick random-walk cho mã TEST qua Kafka thật
        try (KafkaProducer<String, TickEventAvro> producer = buildAvroProducer()) {
            BigDecimal price = new BigDecimal("100.0000");
            for (int i = 0; i < 50; i++) {
                double drift = 1 + (ThreadLocalRandom.current().nextDouble() - 0.5) * 0.01;
                price = price.multiply(BigDecimal.valueOf(drift)).setScale(4, RoundingMode.HALF_UP);
                TickEventAvro tick = TickEventAvro.newBuilder()
                        .setSymbol("TEST").setPrice(price)
                        .setVolume(10).setEventTime(System.currentTimeMillis()).build();
                producer.send(new ProducerRecord<>("stock.ticks", "TEST", tick));
            }
            producer.flush();
        }

        // Chờ pipeline xử lý xong rồi assert qua REST API thật
        RestTemplate rest = new RestTemplate();
        await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(500))
                .untilAsserted(() -> {
                    ResponseEntity<Map> resp = rest.getForEntity(
                            "http://localhost:" + port + "/api/v1/marketdata/TEST", Map.class);
                    assertThat(resp.getStatusCode().is2xxSuccessful()).isTrue();
                    Map<?, ?> body = resp.getBody();
                    assertThat(body).isNotNull();
                    assertThat(body.get("symbol")).isEqualTo("TEST");
                    assertThat(body.get("riskLevel")).isIn("LOW", "MEDIUM", "HIGH");
                    // volatility phải được tính ra (>= 0) sau 50 tick
                    assertThat(new BigDecimal(body.get("volatility").toString()))
                            .isGreaterThanOrEqualTo(BigDecimal.ZERO);
                });
    }

    @Test
    void aPoisonRecordReachesDltAndReplayAdvancesOnlyNewerPrices() throws Exception {
        awaitListenerAssignment();
        RestTemplate http = new RestTemplate();
        String pricing = "http://localhost:" + port + "/api/v1";
        String dlt = pricing + "/admin/dlt";
        long firstTime = System.currentTimeMillis() - 1_000;
        try (var producer = buildAvroProducer()) {
            var first = producer.send(new ProducerRecord<>("stock.ticks", "REPLAY", tick("100.0000", firstTime))).get();
            try (var raw = new KafkaProducer<String, byte[]>(Map.of(
                    ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                    ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                    ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class))) {
                raw.send(new ProducerRecord<>("stock.ticks", first.partition(), "REPLAY", new byte[]{1, 2, 3})).get();
            }
            producer.send(new ProducerRecord<>("stock.ticks", "REPLAY", tick("101.0000", firstTime + 1))).get();

            HttpHeaders read = new HttpHeaders();
            read.set("X-API-KEY", "demo-key");
            await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
                var summary = http.exchange(dlt, org.springframework.http.HttpMethod.GET,
                        new HttpEntity<>(read), Map.class).getBody();
                assertThat((Number) summary.get("total")).isEqualTo(1);
                var poison = (Map<?, ?>) ((List<?>) summary.get("messages")).get(0);
                assertThat(poison.get("value")).isEqualTo("<3 byte> 010203");
                assertPrice(http, pricing, "101.0000");
            });

            var metadata = producer.send(new ProducerRecord<>("stock.ticks.DLT", 0, "REPLAY",
                    tick("102.0000", firstTime + 2), List.of(new RecordHeader(KafkaHeaders.DLT_ORIGINAL_TOPIC,
                            "stock.ticks".getBytes(StandardCharsets.UTF_8))))).get();
            HttpHeaders admin = new HttpHeaders();
            admin.set("X-API-KEY", "test-replay-key");
            String replayUrl = dlt + "/0/" + metadata.offset() + "/replay";
            assertThat(http.postForEntity(replayUrl, new HttpEntity<>(admin), Map.class).getStatusCode().value())
                    .isEqualTo(202);
            await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> assertPrice(http, pricing, "102.0000"));

            producer.send(new ProducerRecord<>("stock.ticks", "REPLAY", tick("103.0000", firstTime + 3))).get();
            await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> assertPrice(http, pricing, "103.0000"));
            http.postForEntity(replayUrl, new HttpEntity<>(admin), Map.class);
            await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(10))
                    .untilAsserted(() -> assertPrice(http, pricing, "103.0000"));
        }
    }

    private void awaitListenerAssignment() {
        await().atMost(Duration.ofSeconds(30)).until(() -> listeners.getListenerContainers().stream()
                .anyMatch(container -> container.getAssignedPartitions() != null
                        && !container.getAssignedPartitions().isEmpty()));
    }

    private static TickEventAvro tick(String price, long time) {
        return TickEventAvro.newBuilder().setSymbol("REPLAY").setPrice(new BigDecimal(price))
                .setVolume(10).setEventTime(time).build();
    }

    private static void assertPrice(RestTemplate http, String pricing, String expected) {
        var body = http.getForObject(pricing + "/marketdata/REPLAY", Map.class);
        assertThat(new BigDecimal(body.get("lastPrice").toString())).isEqualByComparingTo(expected);
    }

    private KafkaProducer<String, TickEventAvro> buildAvroProducer() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class);
        props.put("schema.registry.url", "mock://pricing-it");   // cùng scope với app
        return new KafkaProducer<>(props);
    }
}
