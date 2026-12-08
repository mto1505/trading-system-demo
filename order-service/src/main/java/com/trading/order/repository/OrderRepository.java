package com.trading.order.repository;

import com.trading.order.entity.OrderEntity;
import jakarta.persistence.QueryHint;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.JpaSpecificationExecutor;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.jpa.repository.QueryHints;
import org.springframework.data.repository.query.Param;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

public interface OrderRepository extends JpaRepository<OrderEntity, Long>,
        JpaSpecificationExecutor<OrderEntity> {   // bộ lọc động của GET /orders (OrderSpecs)
    Optional<OrderEntity> findByClientOrderId(String clientOrderId);
    Optional<OrderEntity> findByOrderId(String orderId);

    /*
     * Phân trang là BẮT BUỘC cho endpoint liệt kê, không phải tuỳ chọn.
     * Bảng orders giữ MỌI lệnh kể cả REJECTED để phục vụ audit, nên nó chỉ có
     * tăng. Một `findAll()` không giới hạn sẽ kéo cả bảng vào heap 336Mi của pod
     * và giết nó bằng OOM - và sự cố đó chỉ xảy ra ở môi trường có dữ liệu thật,
     * không bao giờ lộ ra lúc dev.
     */
    Page<OrderEntity> findAllByStatus(String status, Pageable pageable);

    Page<OrderEntity> findAllByAccountId(String accountId, Pageable pageable);

    Page<OrderEntity> findAllByAccountIdAndStatus(String accountId, String status, Pageable pageable);

    // ------------------------------------------------------------ thống kê
    // Một GROUP BY thay cho N lần `count` theo từng status: UI trước đây tốn 4-5 request
    // mỗi 4 giây, ăn chung hạn mức RateLimiter với POST đặt lệnh.
    @Query("select o.status, count(o) from OrderEntity o group by o.status")
    List<Object[]> countByStatus();

    @Query("select o.status, count(o) from OrderEntity o where o.accountId = :acc group by o.status")
    List<Object[]> countByStatusForAccount(@Param("acc") String accountId);

    /** Lệnh ACCEPTED cũ nhất - dùng partial index idx_orders_pending (V2). */
    @Query("select min(o.createdAt) from OrderEntity o where o.status = 'ACCEPTED'")
    Optional<Instant> oldestAcceptedAt();

    // ------------------------------------------------------------- vị thế
    interface Fill {
        String getSymbol();
        String getSide();
        long getQuantity();
        BigDecimal getPrice();
    }

    // The order service projects full fills from stock.executions onto the original account's orders.
    @Query("""
            select o.symbol as symbol, o.side as side, o.filledQty as quantity, o.avgFillPrice as price
            from OrderEntity o
            where o.accountId = :acc and o.status = 'FILLED' and o.filledQty > 0
              and o.avgFillPrice is not null
            order by o.symbol, coalesce(o.filledAt, o.updatedAt, o.createdAt), o.id
            """)
    @QueryHints(@QueryHint(name = "org.hibernate.fetchSize", value = "500"))
    Stream<Fill> fillsForAccount(@Param("acc") String accountId);

    /** Tài khoản có nhiều lệnh nhất - gợi ý cho ô chọn tài khoản ở UI. */
    @Query(value = """
            SELECT account_id, count(*) FROM ordersvc.orders
            GROUP BY account_id ORDER BY count(*) DESC LIMIT :n
            """, nativeQuery = true)
    List<Object[]> topAccounts(@Param("n") int limit);
}
