package com.financial.system.orchestrator.controller;

import com.financial.system.orchestrator.entity.PaymentOrder;
import com.financial.system.orchestrator.repository.PaymentOrderRepository;
import com.financial.system.orchestrator.service.PaymentSagaOrchestrator;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;
import java.util.Map;

@RestController
@RequestMapping("/api/payments")
public class PaymentController {

    private final PaymentSagaOrchestrator orchestrator;
    private final PaymentOrderRepository repository;

    public PaymentController(PaymentSagaOrchestrator orchestrator, PaymentOrderRepository repository) {
        this.orchestrator = orchestrator;
        this.repository = repository;
    }

    @PostMapping
    public ResponseEntity<?> initiatePayment(
            @RequestParam String userId,
            @RequestParam BigDecimal amount,
            @RequestParam(defaultValue = "false") boolean simulateFailure) {

        PaymentOrder order = orchestrator.startPayment(userId, amount, simulateFailure);
        return ResponseEntity.ok(Map.of(
                "paymentId", order.getPaymentId(),
                "userId", order.getUserId(),
                "amount", order.getAmount(),
                "status", order.getStatus(),
                "message", "Payment Saga initiated across Kafka"
        ));
    }

    @GetMapping("/{paymentId}")
    public ResponseEntity<?> getPaymentStatus(@PathVariable String paymentId) {
        return repository.findByPaymentId(paymentId)
                .map(order -> ResponseEntity.ok(Map.of(
                        "paymentId", order.getPaymentId(),
                        "userId", order.getUserId(),
                        "amount", order.getAmount(),
                        "status", order.getStatus(),
                        "failureReason", order.getFailureReason() != null ? order.getFailureReason() : "",
                        "updatedAt", order.getUpdatedAt()
                )))
                .orElse(ResponseEntity.notFound().build());
    }
}
