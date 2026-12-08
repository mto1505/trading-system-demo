package com.trading.pricing.consumer;

import com.trading.common.model.EnrichedMarketData;
import com.trading.common.avro.TickEventAvro;
import com.trading.common.model.TickEvent;
import com.trading.pricing.service.RiskCalculator;
import com.trading.pricing.service.SnapshotStore;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.core.log.LogAccessor;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.kafka.support.serializer.SerializationUtils;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.TimeUnit;

@Slf4j
@Component
public class TickConsumer {

    public static final String REPLAY_HEADER = "trading-dlt-replay";
    private static final LogAccessor KAFKA_LOG = new LogAccessor(TickConsumer.class);

    private final RiskCalculator riskCalculator;
    private final SnapshotStore snapshotStore;
    private final KafkaTemplate<String, EnrichedMarketData> enrichedTemplate;
    private final Timer processingTimer;
    private final Timer e2eLatencyTimer;

    public TickConsumer(RiskCalculator riskCalculator,
                        SnapshotStore snapshotStore,
                        KafkaTemplate<String, EnrichedMarketData> enrichedTemplate,
                        MeterRegistry registry) {
        this.riskCalculator = riskCalculator;
        this.snapshotStore = snapshotStore;
        this.enrichedTemplate = enrichedTemplate;
        // Metric quan trọng nhất của hệ thống trading:
        this.processingTimer = Timer.builder("pricing.batch.process")
                .description("Thoi gian xu ly 1 batch tick")
                .publishPercentiles(0.5, 0.95, 0.99)   // p50/p95/p99 hien tren Grafana
                .register(registry);
        this.e2eLatencyTimer = Timer.builder("pricing.e2e.latency")
                .description("Latency tu nguon toi khi tinh xong")
                .publishPercentiles(0.5, 0.95, 0.99)
                .register(registry);
    }

    /**
     * BATCH LISTENER: xử lý cả lô tick trong 1 lần gọi.
     * Toàn bộ hot path chỉ gồm: tính toán in-memory + put map + send async.
     * KHÔNG có blocking I/O nào ở đây.
     */
    @KafkaListener(topics = "stock.ticks", containerFactory = "tickListenerFactory")
    public void onTicks(List<ConsumerRecord<String, TickEventAvro>> records) {
        long start = System.nanoTime();
        long now = System.currentTimeMillis();

        for (var record : records) {
            if (record.value() == null) {
                var error = SerializationUtils.getExceptionFromHeader(record,
                        SerializationUtils.VALUE_DESERIALIZER_EXCEPTION_HEADER, KAFKA_LOG);
                if (error != null) {
                    throw new BatchListenerFailedException("Cannot deserialize stock tick", error, record);
                }
            }
            try {
                TickEvent tick = toTick(record.value());
                EnrichedMarketData enriched;
                if (record.headers().lastHeader(REPLAY_HEADER) != null) {
                    var replay = riskCalculator.onReplay(tick);
                    if (replay.isEmpty()) {
                        log.info("Skipped stale DLT replay or missing live baseline: {} {}",
                                tick.symbol(), record.headers().lastHeader(REPLAY_HEADER));
                        continue;
                    }
                    enriched = replay.get();
                } else {
                    enriched = riskCalculator.onTick(tick);
                }
                snapshotStore.update(enriched);
                enrichedTemplate.send("stock.enriched", enriched.symbol(), enriched); // async
                e2eLatencyTimer.record(Math.max(0, now - tick.eventTime()), TimeUnit.MILLISECONDS);
            } catch (RuntimeException e) {
                throw new BatchListenerFailedException("Cannot process stock tick", e, record);
            }
        }
        processingTimer.record(System.nanoTime() - start, TimeUnit.NANOSECONDS);
    }

    public static TickEvent toTick(TickEventAvro avro) {
        if (avro == null || avro.getSymbol() == null || avro.getSymbol().isBlank()
                || avro.getPrice() == null || avro.getPrice().signum() <= 0 || avro.getEventTime() <= 0) {
            throw new IllegalArgumentException("Tick requires a symbol, positive price and event time");
        }
        return new TickEvent(avro.getSymbol(), avro.getPrice(), avro.getVolume(), avro.getEventTime());
    }
}
