package com.trading.common.model;

import java.math.BigDecimal;

/**
 * Kết quả xử lý lệnh do matching-engine phát ngược về (topic stock.executions).
 * Đây là "reply leg" của SAGA CHOREOGRAPHY:
 *   order-service --stock.orders--> matching-engine --stock.executions--> order-service
 *
 * status: FILLED | REJECTED  (REJECTED = matching từ chối vì luật giao dịch,
 * khác với REJECTED lúc pre-trade check ở order-service)
 *       | CANCELED         (yêu cầu huỷ tới trước lệnh - lệnh sẽ không bao giờ khớp)
 *       | CANCEL_REJECTED  (yêu cầu huỷ tới sau khi lệnh đã được xử lý - quá muộn).
 */
public record ExecutionReport(
        String orderId,
        String clientOrderId,
        String symbol,
        String side,
        String status,
        String reason,
        BigDecimal fillPrice,
        Long filledQty,
        long execTime
) {
    public static final String FILLED = "FILLED";
    public static final String CANCELED = "CANCELED";
    public static final String CANCEL_REJECTED = "CANCEL_REJECTED";
}
