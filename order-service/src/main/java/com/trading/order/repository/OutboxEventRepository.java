package com.trading.order.repository;

import com.trading.order.entity.OutboxEventEntity;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;

public interface OutboxEventRepository extends JpaRepository<OutboxEventEntity, Long> {

    /**
     * FOR UPDATE SKIP LOCKED: nhiều pod relay chạy song song, mỗi pod khoá
     * một lô event khác nhau, KHÔNG chờ nhau, KHÔNG gửi trùng lô của nhau.
     * (Trùng vẫn có thể xảy ra khi crash giữa chừng - at-least-once by design.)
     */
    @Query(value = """
            SELECT * FROM ordersvc.outbox_event
            WHERE published_at IS NULL
            ORDER BY id
            LIMIT :n
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<OutboxEventEntity> lockUnpublishedBatch(@Param("n") int n);

    /**
     * Khoá event ORDER_ACCEPTED CHƯA publish của một lệnh, để huỷ lệnh.
     *
     * FOR UPDATE có CHỜ (không SKIP LOCKED): relay có thể đang giữ đúng dòng này. Hai kết cục:
     *  - relay gửi được -> commit published_at -> Postgres (READ COMMITTED) đánh giá lại WHERE
     *    trên bản mới -> trả rỗng -> "đã gửi", đúng sự thật;
     *  - relay thất bại (Kafka chết) -> rollback -> dòng vẫn chưa publish -> huỷ được.
     * SKIP LOCKED sẽ trả "đã gửi" cho cả trường hợp thứ hai - mà Kafka chết lại chính là lúc
     * người dùng cần huỷ nhất (relay giữ khoá tới ~7s mỗi lần thử, chỉ nhả 0.5s).
     * Thời gian chờ bị chặn bởi setLockTimeout() gọi ngay trước trong cùng transaction.
     */
    @Query(value = """
            SELECT * FROM ordersvc.outbox_event
            WHERE aggregate_id = :orderId AND event_type = 'ORDER_ACCEPTED' AND published_at IS NULL
            FOR UPDATE
            """, nativeQuery = true)
    List<OutboxEventEntity> lockPendingForOrder(@Param("orderId") String orderId);

    /**
     * Giới hạn thời gian chờ khoá cho PHẦN CÒN LẠI của transaction hiện tại (SET LOCAL).
     * Phải LỚN HƠN thời gian relay giữ khoá khi gửi thất bại = max.block.ms (2s, KafkaConfig)
     * + `.get(5, SECONDS)` (OutboxRelay) = 7s. Ba con số ở hai module - đổi một cái nhớ xem hai cái kia.
     */
    @Modifying
    @Query(value = "SET LOCAL lock_timeout = '10s'", nativeQuery = true)
    void setLockTimeout();

    /** [số event chờ, created_at cũ nhất] - chỉ đụng partial index idx_outbox_unpublished. */
    @Query(value = "SELECT count(*), min(created_at) FROM ordersvc.outbox_event WHERE published_at IS NULL",
           nativeQuery = true)
    List<Object[]> pendingStats();
}
