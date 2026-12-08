package com.trading.order.service;

import java.util.Map;
import java.util.Set;

/**
 * MÁY TRẠNG THÁI LỆNH - hai vai trò:
 *
 *  1. Chặn chuyển trạng thái vô lý (lệnh đã FILLED không thể quay lại ACCEPTED).
 *  2. LÀ MỘT LỚP IDEMPOTENCY MIỄN PHÍ: execution report tới lần thứ hai sẽ thấy
 *     lệnh đã ở trạng thái cuối -> transition không hợp lệ -> bỏ qua.
 *     Không cần thêm bảng processed_event ở phía order-service.
 *
 * Trạng thái cuối (terminal) không có đường ra - đơn giản hoá có chủ đích:
 * hệ chưa hỗ trợ partial fill (khớp một phần). Muốn hỗ trợ thì cần thêm
 * PARTIALLY_FILLED với self-loop và cộng dồn filledQty.
 */
public final class OrderStateMachine {

    public static final String ACCEPTED = "ACCEPTED";
    public static final String FILLED = "FILLED";
    public static final String REJECTED = "REJECTED";
    public static final String REJECTED_BY_MATCHING = "REJ_MATCH";
    /** Đã gửi yêu cầu huỷ, chờ matching-engine trả lời (xem OrderCancelService). */
    public static final String CANCEL_PENDING = "CANCEL_PENDING";
    /** matching-engine xác nhận: lệnh chưa từng được khớp và sẽ không bao giờ khớp. */
    public static final String CANCELED = "CANCELED";

    /** Mọi trạng thái - dùng cho thống kê để trạng thái chưa có lệnh nào vẫn ra số 0. */
    public static final java.util.List<String> ALL =
            java.util.List.of(ACCEPTED, FILLED, REJECTED, REJECTED_BY_MATCHING, CANCEL_PENDING, CANCELED);

    /*
     * CANCEL_PENDING -> FILLED | REJ_MATCH là "huỷ thua cuộc đua": lệnh đã tới matching trước
     * yêu cầu huỷ. Đó là kết cục hợp lệ, không phải lỗi - matching nói lệnh đã khớp thì nó ĐÃ khớp.
     * CANCELED chỉ đạt được khi matching xác nhận, nên nó thật sự là trạng thái cuối.
     */
    private static final Map<String, Set<String>> ALLOWED = Map.of(
            ACCEPTED, Set.of(FILLED, REJECTED_BY_MATCHING, CANCEL_PENDING),
            CANCEL_PENDING, Set.of(CANCELED, FILLED, REJECTED_BY_MATCHING),
            FILLED, Set.of(),
            REJECTED, Set.of(),
            REJECTED_BY_MATCHING, Set.of(),
            CANCELED, Set.of()
    );

    private OrderStateMachine() {}

    public static boolean canTransition(String from, String to) {
        return ALLOWED.getOrDefault(from, Set.of()).contains(to);
    }
}
