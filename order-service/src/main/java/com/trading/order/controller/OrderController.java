package com.trading.order.controller;

import com.trading.common.model.OrderResult;
import com.trading.order.entity.OrderEntity;
import com.trading.order.model.OrderRequest;
import com.trading.order.model.OrderView;
import com.trading.order.repository.OrderRepository;
import com.trading.order.service.OrderCancelService;
import com.trading.order.service.OrderQueryService;
import com.trading.order.service.OrderService;
import com.trading.order.stream.OrderStreamHub;
import io.github.resilience4j.ratelimiter.RequestNotPermitted;
import io.github.resilience4j.ratelimiter.annotation.RateLimiter;
import jakarta.validation.Valid;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.dao.PessimisticLockingFailureException;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.http.HttpStatus;
import org.springframework.http.CacheControl;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

@CrossOrigin("*")
@RestController
@RequestMapping("/api/v1/orders")
public class OrderController {

    /** Tran cung cho size: khong de client tu dat 1_000_000 roi keo sap pod. */
    private static final int MAX_PAGE_SIZE = 200;

    private final OrderService orderService;
    /* Doc thang tu repository: cac endpoint GET chi la truy van thuan, khong co
     * nghiep vu nao de dat trong OrderService. */
    private final OrderRepository orderRepository;
    private final OrderQueryService queryService;
    private final OrderCancelService cancelService;
    private final OrderStreamHub streamHub;

    public OrderController(OrderService orderService, OrderRepository orderRepository,
                           OrderQueryService queryService, OrderCancelService cancelService,
                           OrderStreamHub streamHub) {
        this.orderService = orderService;
        this.orderRepository = orderRepository;
        this.queryService = queryService;
        this.cancelService = cancelService;
        this.streamHub = streamHub;
    }

    /**
     * RateLimiter 200 req/s (cấu hình trong yml): chặn máy đặt lệnh loạn /
     * client bug retry vô hạn trước khi nó đè chết DB và Kafka.
     * Vượt ngưỡng -> RequestNotPermitted -> HTTP 429 (handler bên dưới).
     */
    @PostMapping
    @RateLimiter(name = "orders")
    public ResponseEntity<OrderResult> place(@Valid @RequestBody OrderRequest request) {
        OrderResult result = orderService.placeOrder(request);
        HttpStatus status = "ACCEPTED".equals(result.status())
                ? HttpStatus.CREATED : HttpStatus.UNPROCESSABLE_ENTITY;
        return ResponseEntity.status(status).body(result);
    }


    /**
     * Liệt kê lệnh, mới nhất trước.
     *
     * LUÔN phân trang: bảng orders giữ cả lệnh REJECTED để audit nên chỉ có
     * tăng. `size` bị chặn cứng ở 200 - không để client tự đặt 1_000_000 rồi
     * kéo sập pod.
     *
     * Lọc theo status, accountId, symbol, side, khoảng thời gian [from, to) (ISO-8601);
     * để trống là không lọc. Mỗi bộ lọc có index (account|symbol|status, created_at) - V3.
     */
    @GetMapping
    @RateLimiter(name = "orders")
    public Page<OrderView> list(
            @RequestParam(required = false) String status,
            @RequestParam(required = false) String accountId,
            @RequestParam(required = false) String symbol,
            @RequestParam(required = false) String side,
            @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant from,
            @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant to,
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "20") int size) {

        if (from != null && to != null && from.isAfter(to)) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "from must be at or before to");
        }
        int safeSize = Math.min(Math.max(size, 1), MAX_PAGE_SIZE);
        Pageable p = PageRequest.of(Math.max(page, 0), safeSize,
                Sort.by(Sort.Direction.DESC, "createdAt", "id"));

        return orderRepository.findAll(
                OrderQueryService.filter(upper(status), trim(accountId), upper(symbol), upper(side), from, to), p)
                .map(OrderView::from);
    }

    /**
     * Số lệnh theo từng trạng thái + lệnh ACCEPTED cũ nhất + hàng đợi outbox, trong MỘT request.
     * Trước đây UI gọi `?size=1&status=X` cho từng trạng thái - mỗi lần ăn một suất RateLimiter.
     */
    @GetMapping("/stats")
    @RateLimiter(name = "orders")
    public OrderQueryService.Stats stats(@RequestParam(required = false) String accountId) {
        return queryService.stats(trim(accountId));
    }

    /**
     * Yêu cầu huỷ lệnh. Kết quả cuối do matching-engine quyết (OrderCancelService):
     *   202 CANCEL_PENDING - đã gửi yêu cầu; theo dõi tới CANCELED hoặc FILLED/REJ_MATCH (quá muộn).
     *       `withdrawn=true`: đã rút lệnh gốc khỏi outbox, gần như chắc chắn huỷ thành công.
     *   200 - lệnh đã ở CANCEL_PENDING/CANCELED (gọi lại: idempotent)
     *   404 - không có lệnh
     *   409 + code: NOT_CANCELABLE (trạng thái cuối) | CONFLICT (sửa song song) | RELAY_BUSY
     */
    @PostMapping("/{clientOrderId}/cancel")
    @RateLimiter(name = "orders")
    public ResponseEntity<?> cancel(@PathVariable String clientOrderId) {
        return cancelOrder(clientOrderId, false);
    }

    @DeleteMapping("/{orderId}")
    @RateLimiter(name = "orders")
    public ResponseEntity<?> delete(@PathVariable String orderId) {
        return cancelOrder(orderId, true);
    }

    private ResponseEntity<?> cancelOrder(String id, boolean serverId) {
        OrderCancelService.Result r;
        try {
            r = serverId ? cancelService.cancelByOrderId(id) : cancelService.cancel(id);
        } catch (OptimisticLockingFailureException e) {
            return conflict("CONFLICT", "Lệnh vừa bị cập nhật song song (có thể execution report vừa tới) - tải lại rồi thử lại.", null);
        } catch (PessimisticLockingFailureException e) {
            // lock_timeout 10s: relay giữ dòng outbox lâu hơn giới hạn 2s + 5s đã tính
            return conflict("RELAY_BUSY", "Outbox relay đang giữ lệnh này để gửi sang Kafka - thử huỷ lại sau vài giây.", null);
        }
        return switch (r.outcome()) {
            case REQUESTED -> {
                Map<String, Object> body = new LinkedHashMap<>();
                body.put("order", OrderView.from(r.order()));
                body.put("withdrawn", r.withdrawn());
                yield ResponseEntity.status(HttpStatus.ACCEPTED).body(body);
            }
            case ALREADY -> ResponseEntity.ok(Map.of("order", OrderView.from(r.order()), "withdrawn", false));
            case NOT_FOUND -> ResponseEntity.notFound().build();
            case NOT_CANCELABLE -> conflict("NOT_CANCELABLE",
                    "Lệnh đang ở trạng thái " + r.order().getStatus() + " - không còn huỷ được.", r.order());
        };
    }

    /**
     * Server-Sent Events: lô thay đổi trạng thái lệnh mỗi 500ms (OrderStreamHub).
     * Không gắn RateLimiter: một kết nối dài, không phải một request mỗi sự kiện.
     */
    @GetMapping(path = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public ResponseEntity<SseEmitter> stream() {
        SseEmitter e = streamHub.connect();
        return e == null ? ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).build()
                : ResponseEntity.ok().cacheControl(CacheControl.noCache().noTransform())
                        .header("X-Accel-Buffering", "no").body(e);
    }

    private static ResponseEntity<Map<String, Object>> conflict(String code, String message, OrderEntity order) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("code", code);
        body.put("error", message);
        if (order != null) body.put("order", OrderView.from(order));
        return ResponseEntity.status(HttpStatus.CONFLICT).body(body);
    }

    private static String trim(String v) {
        return v == null || v.isBlank() ? null : v.trim();
    }

    private static String upper(String v) {
        String t = trim(v);
        return t == null ? null : t.toUpperCase(Locale.ROOT);
    }

    /**
     * Tra một lệnh theo clientOrderId - khoá mà CLIENT tự sinh, nên tra được
     * ngay cả khi client không giữ orderId do server cấp.
     *
     * Dùng clientOrderId chứ không dùng orderId vì đây chính là chìa khoá
     * idempotency: client timeout rồi muốn biết lệnh cũ ra sao thì nó chỉ có
     * trong tay clientOrderId.
     */
    @GetMapping("/{clientOrderId}")
    @RateLimiter(name = "orders")
    public ResponseEntity<OrderView> getByClientOrderId(@PathVariable String clientOrderId) {
        return orderRepository.findByClientOrderId(clientOrderId)
                .map(OrderView::from)
                .map(ResponseEntity::ok)
                .orElseGet(() -> ResponseEntity.notFound().build());
    }
    @ExceptionHandler(RequestNotPermitted.class)
    public ResponseEntity<Map<String, String>> rateLimited() {
        return ResponseEntity.status(HttpStatus.TOO_MANY_REQUESTS)
                .body(Map.of("error", "rate limit exceeded, retry later"));
    }
}
