package com.trading.common.model;

import java.math.BigDecimal;

/**
 * Kết quả lệnh: order-service -> topic stock.orders -> hệ thống khớp lệnh.
 *
 * Trên stock.orders có hai loại message, phân biệt bằng `status`:
 *   ACCEPTED - lệnh cần khớp
 *   CANCEL   - yêu cầu huỷ lệnh cùng clientOrderId (cùng key = symbol)
 * THỨ TỰ TRIỂN KHAI: matching-engine phải lên bản hiểu CANCEL TRƯỚC order-service, nếu không
 * bản cũ sẽ coi CANCEL như một lệnh mới và KHỚP nó.
 */
public record OrderResult(
        String orderId,
        String clientOrderId,   // id phía client -> chìa khoá idempotency/dedupe downstream
        String status,          // ACCEPTED / REJECTED / CANCEL (yêu cầu huỷ)
        String reason,
        String symbol,
        String side,
        BigDecimal price,
        long quantity,
        BigDecimal refPrice,
        String riskLevel,
        long timestamp
) {
    public static final String CANCEL = "CANCEL";
}
