package com.financial.system.wallet.listener;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.financial.system.wallet.service.WalletLockService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.Map;

@Component
public class WalletKafkaConsumer {

    private static final Logger log = LoggerFactory.getLogger(WalletKafkaConsumer.class);

    private final WalletLockService walletLockService;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper();

    public WalletKafkaConsumer(WalletLockService walletLockService, KafkaTemplate<String, String> kafkaTemplate) {
        this.walletLockService = walletLockService;
        this.kafkaTemplate = kafkaTemplate;
    }

    @KafkaListener(topics = "wallet-commands", groupId = "wallet-service-group")
    public void consumeCommand(String message) {
        try {
            Map<String, Object> command = objectMapper.readValue(message, Map.class);
            String cmd = (String) command.get("command");
            String paymentId = (String) command.get("paymentId");
            String userId = (String) command.get("userId");
            BigDecimal amount = new BigDecimal(command.get("amount").toString());
            boolean simulateFailure = Boolean.TRUE.equals(command.get("simulateFailure"));

            log.info("[Wallet Kafka Received] Command: {} for Payment: {} User: {} Amount: {}", cmd, paymentId, userId, amount);

            if ("RESERVE_BALANCE".equals(cmd)) {
                try {
                    // Idempotent + Pessimistic Lock + Transactional Outbox in ONE ACID transaction
                    boolean newlyProcessed = walletLockService.processIdempotentReserve(paymentId, userId, amount);
                    if (!newlyProcessed) {
                        log.warn("[Wallet Kafka Duplicate] Skipping already processed RESERVE_BALANCE for Payment {}", paymentId);
                        return;
                    }
                    log.info("[Wallet Balance Reserved] Successfully deducted {} for Payment {}", amount, paymentId);

                    sendEvent("wallet-events", paymentId, Map.of(
                            "event", "BALANCE_RESERVED",
                            "paymentId", paymentId,
                            "userId", userId,
                            "amount", amount,
                            "simulateFailure", simulateFailure
                    ));

                } catch (Exception e) {
                    log.warn("[Wallet Reserve Failed] Payment {}: {}", paymentId, e.getMessage());
                    sendEvent("wallet-events", paymentId, Map.of(
                            "event", "BALANCE_RESERVE_FAILED",
                            "paymentId", paymentId,
                            "reason", e.getMessage()
                    ));
                }

            } else if ("REFUND_BALANCE".equals(cmd)) {
                // Idempotent Compensating Transaction
                boolean newlyRefunded = walletLockService.processIdempotentRefund(paymentId, userId, amount);
                if (!newlyRefunded) {
                    log.warn("[Wallet Kafka Duplicate] Skipping already processed REFUND_BALANCE for Payment {}", paymentId);
                    return;
                }
                log.info("[Wallet Balance Compensated] Refunded {} for Payment {}", amount, paymentId);

                sendEvent("wallet-events", paymentId, Map.of(
                        "event", "BALANCE_REFUNDED",
                        "paymentId", paymentId,
                        "userId", userId,
                        "amount", amount
                ));
            }

        } catch (Exception e) {
            log.error("Failed to parse wallet command", e);
        }
    }

    private void sendEvent(String topic, String key, Object payload) {
        try {
            String json = objectMapper.writeValueAsString(payload);
            kafkaTemplate.send(topic, key, json);
        } catch (JsonProcessingException e) {
            log.error("Failed to serialize wallet event", e);
        }
    }
}
