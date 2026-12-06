package com.financial.system.wallet.entity;

import jakarta.persistence.*;
import java.time.OffsetDateTime;

@Entity
@Table(name = "processed_events")
public class ProcessedEvent {

    @Id
    @Column(name = "idempotency_key", nullable = false, length = 128)
    private String idempotencyKey;

    @Column(name = "payment_id", nullable = false, length = 64)
    private String paymentId;

    @Column(name = "command_type", nullable = false, length = 32)
    private String commandType;

    @Column(name = "processed_at", nullable = false)
    private OffsetDateTime processedAt = OffsetDateTime.now();

    public ProcessedEvent() {
    }

    public ProcessedEvent(String idempotencyKey, String paymentId, String commandType) {
        this.idempotencyKey = idempotencyKey;
        this.paymentId = paymentId;
        this.commandType = commandType;
        this.processedAt = OffsetDateTime.now();
    }

    public String getIdempotencyKey() {
        return idempotencyKey;
    }

    public String getPaymentId() {
        return paymentId;
    }

    public String getCommandType() {
        return commandType;
    }

    public OffsetDateTime getProcessedAt() {
        return processedAt;
    }
}
