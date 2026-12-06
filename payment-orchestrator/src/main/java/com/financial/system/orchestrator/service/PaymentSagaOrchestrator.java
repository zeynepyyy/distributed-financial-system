package com.financial.system.orchestrator.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.financial.system.orchestrator.entity.PaymentOrder;
import com.financial.system.orchestrator.repository.PaymentOrderRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.util.Map;
import java.util.UUID;

@Service
public class PaymentSagaOrchestrator {

    private static final Logger log = LoggerFactory.getLogger(PaymentSagaOrchestrator.class);

    private final PaymentOrderRepository paymentOrderRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper();

    public PaymentSagaOrchestrator(PaymentOrderRepository paymentOrderRepository,
                                  KafkaTemplate<String, String> kafkaTemplate) {
        this.paymentOrderRepository = paymentOrderRepository;
        this.kafkaTemplate = kafkaTemplate;
    }

    // Step 1: Start Payment Saga
    @Transactional
    public PaymentOrder startPayment(String userId, BigDecimal amount, boolean simulateDownstreamFailure) {
        String paymentId = "pay-" + UUID.randomUUID().toString().substring(0, 8);
        PaymentOrder order = new PaymentOrder(paymentId, userId, amount);
        paymentOrderRepository.save(order);

        log.info("[Saga Step 1] Payment started: {} for user: {} amount: {}", paymentId, userId, amount);

        // Send Command to Wallet Service via Kafka
        Map<String, Object> command = Map.of(
                "command", "RESERVE_BALANCE",
                "paymentId", paymentId,
                "userId", userId,
                "amount", amount,
                "simulateFailure", simulateDownstreamFailure
        );

        sendKafkaMessage("wallet-commands", paymentId, command);
        return order;
    }

    // Step 2: Handle Response from Wallet Service
    @KafkaListener(topics = "wallet-events", groupId = "payment-orchestrator-group")
    @Transactional
    public void handleWalletEvent(String message) {
        try {
            Map<String, Object> event = objectMapper.readValue(message, Map.class);
            String eventType = (String) event.get("event");
            String paymentId = (String) event.get("paymentId");
            boolean simulateDownstreamFailure = Boolean.TRUE.equals(event.get("simulateFailure"));

            PaymentOrder order = paymentOrderRepository.findByPaymentId(paymentId)
                    .orElseThrow(() -> new IllegalArgumentException("Order not found: " + paymentId));

            log.info("[Saga Event Received] Event: {} for PaymentId: {}", eventType, paymentId);

            if ("BALANCE_RESERVED".equals(eventType)) {
                order.setStatus(PaymentOrder.PaymentStatus.BALANCE_RESERVED);
                paymentOrderRepository.save(order);

                // Step 3: Next step in Saga - e.g. 3rd party bank gateway execution
                if (simulateDownstreamFailure) {
                    log.warn("[Saga Step 3 Failed] Simulating downstream bank gateway crash! Initiating compensation...");
                    triggerCompensation(order, "Downstream gateway timed out (Simulated Chaos Failure)");
                } else {
                    order.setStatus(PaymentOrder.PaymentStatus.COMPLETED);
                    paymentOrderRepository.save(order);
                    log.info("[Saga Completed Successfully] Payment {} finished!", paymentId);
                }

            } else if ("BALANCE_RESERVE_FAILED".equals(eventType)) {
                order.setStatus(PaymentOrder.PaymentStatus.FAILED);
                order.setFailureReason("Insufficient balance or lock contention");
                paymentOrderRepository.save(order);
                log.warn("[Saga Aborted] Payment {} failed at step 1: Insufficient balance", paymentId);

            } else if ("BALANCE_REFUNDED".equals(eventType)) {
                order.setStatus(PaymentOrder.PaymentStatus.COMPENSATED);
                paymentOrderRepository.save(order);
                log.info("[Saga Compensated Successfully] Money was refunded back to user for Payment {}", paymentId);
            }

        } catch (Exception e) {
            log.error("Failed to process wallet event", e);
        }
    }

    // Step 4: Compensating Transaction (Undo reserved balance)
    private void triggerCompensation(PaymentOrder order, String reason) {
        order.setStatus(PaymentOrder.PaymentStatus.COMPENSATING);
        order.setFailureReason(reason);
        paymentOrderRepository.save(order);

        Map<String, Object> compensateCommand = Map.of(
                "command", "REFUND_BALANCE",
                "paymentId", order.getPaymentId(),
                "userId", order.getUserId(),
                "amount", order.getAmount()
        );

        log.info("[Saga Compensating] Sending REFUND_BALANCE command for Payment {}", order.getPaymentId());
        sendKafkaMessage("wallet-commands", order.getPaymentId(), compensateCommand);
    }

    private void sendKafkaMessage(String topic, String key, Object payload) {
        try {
            String json = objectMapper.writeValueAsString(payload);
            kafkaTemplate.send(topic, key, json);
        } catch (JsonProcessingException e) {
            throw new RuntimeException("Kafka message serialize error", e);
        }
    }
}
