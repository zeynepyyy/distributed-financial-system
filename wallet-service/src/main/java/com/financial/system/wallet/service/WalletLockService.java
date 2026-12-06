package com.financial.system.wallet.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.financial.system.wallet.entity.OutboxEvent;
import com.financial.system.wallet.entity.ProcessedEvent;
import com.financial.system.wallet.entity.Wallet;
import com.financial.system.wallet.repository.OutboxEventRepository;
import com.financial.system.wallet.repository.ProcessedEventRepository;
import com.financial.system.wallet.repository.WalletRepository;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.orm.ObjectOptimisticLockingFailureException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Service
public class WalletLockService {

    private static final Logger log = LoggerFactory.getLogger(WalletLockService.class);

    private final WalletRepository walletRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final ProcessedEventRepository processedEventRepository;
    private final RedissonClient redissonClient;
    private final ObjectMapper objectMapper = new ObjectMapper();

    public WalletLockService(WalletRepository walletRepository,
                             OutboxEventRepository outboxEventRepository,
                             ProcessedEventRepository processedEventRepository,
                             RedissonClient redissonClient) {
        this.walletRepository = walletRepository;
        this.outboxEventRepository = outboxEventRepository;
        this.processedEventRepository = processedEventRepository;
        this.redissonClient = redissonClient;
    }

    // ==========================================
    // 1. JPA OPTIMISTIC LOCKING (with Exponential Backoff Retry)
    // ==========================================
    public boolean deductWithOptimisticLock(String userId, BigDecimal amount, int maxRetries) {
        int attempt = 0;
        long backoff = 20; // initial backoff 20ms

        while (attempt < maxRetries) {
            try {
                return executeOptimisticDeduct(userId, amount);
            } catch (ObjectOptimisticLockingFailureException e) {
                attempt++;
                log.warn("Optimistic lock conflict for user {} on attempt {}/{}. Backoff: {}ms", userId, attempt, maxRetries, backoff);
                if (attempt >= maxRetries) {
                    throw new RuntimeException("Optimistic lock failed after " + maxRetries + " retries due to high contention", e);
                }
                try {
                    Thread.sleep(backoff);
                    backoff = Math.min(backoff * 2, 500); // exponential backoff capped at 500ms
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException("Retry interrupted", ie);
                }
            }
        }
        return false;
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    protected boolean executeOptimisticDeduct(String userId, BigDecimal amount) {
        Wallet wallet = walletRepository.findByUserId(userId)
                .orElseThrow(() -> new IllegalArgumentException("Wallet not found for user: " + userId));

        if (wallet.getBalance().compareTo(amount) < 0) {
            throw new IllegalStateException("Insufficient balance. Current: " + wallet.getBalance() + ", Requested: " + amount);
        }

        wallet.setBalance(wallet.getBalance().subtract(amount));
        walletRepository.save(wallet); // Will throw ObjectOptimisticLockingFailureException if version changed
        return true;
    }

    // ==========================================
    // 2. POSTGRESQL PESSIMISTIC LOCKING (SELECT ... FOR UPDATE)
    // ==========================================
    @Transactional(isolation = Isolation.READ_COMMITTED)
    public boolean deductWithPessimisticLock(String userId, BigDecimal amount) {
        Wallet wallet = walletRepository.findByUserIdWithPessimisticLock(userId)
                .orElseThrow(() -> new IllegalArgumentException("Wallet not found for user: " + userId));

        if (wallet.getBalance().compareTo(amount) < 0) {
            throw new IllegalStateException("Insufficient balance. Current: " + wallet.getBalance() + ", Requested: " + amount);
        }

        wallet.setBalance(wallet.getBalance().subtract(amount));
        walletRepository.save(wallet);
        return true;
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public boolean refundWithPessimisticLock(String userId, BigDecimal amount) {
        Wallet wallet = walletRepository.findByUserIdWithPessimisticLock(userId)
                .orElseThrow(() -> new IllegalArgumentException("Wallet not found for user: " + userId));

        wallet.setBalance(wallet.getBalance().add(amount));
        walletRepository.save(wallet);
        log.info("Successfully refunded {} to user {}", amount, userId);
        return true;
    }

    // ==========================================
    // 3. REDIS DISTRIBUTED LOCK (Redlock via Redisson with Watchdog)
    // ==========================================
    public boolean deductWithRedisLock(String userId, BigDecimal amount) {
        String lockKey = "lock:wallet:" + userId;
        RLock lock = redissonClient.getLock(lockKey);

        try {
            // wait up to 5 seconds to acquire lock, automatic lease renewal via Watchdog (-1)
            boolean isLocked = lock.tryLock(5, -1, TimeUnit.SECONDS);
            if (!isLocked) {
                throw new RuntimeException("Could not acquire Redis distributed lock for user: " + userId);
            }

            return executeRedisLockedDeduct(userId, amount);

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Redis lock acquisition interrupted", e);
        } finally {
            if (lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    protected boolean executeRedisLockedDeduct(String userId, BigDecimal amount) {
        Wallet wallet = walletRepository.findByUserId(userId)
                .orElseThrow(() -> new IllegalArgumentException("Wallet not found for user: " + userId));

        if (wallet.getBalance().compareTo(amount) < 0) {
            throw new IllegalStateException("Insufficient balance. Current: " + wallet.getBalance() + ", Requested: " + amount);
        }

        wallet.setBalance(wallet.getBalance().subtract(amount));
        walletRepository.save(wallet);
        return true;
    }

    // ==========================================
    // 4. TRANSACTIONAL OUTBOX PATTERN (Zero Dual-Write via Debezium WAL CDC)
    // ==========================================
    @Transactional(isolation = Isolation.READ_COMMITTED)
    public String deductWithTransactionalOutbox(String userId, BigDecimal amount) {
        Wallet wallet = walletRepository.findByUserIdWithPessimisticLock(userId)
                .orElseThrow(() -> new IllegalArgumentException("Wallet not found for user: " + userId));

        if (wallet.getBalance().compareTo(amount) < 0) {
            throw new IllegalStateException("Insufficient balance. Current: " + wallet.getBalance() + ", Requested: " + amount);
        }

        wallet.setBalance(wallet.getBalance().subtract(amount));
        walletRepository.save(wallet);

        String eventId = "evt-" + UUID.randomUUID().toString().substring(0, 8);
        try {
            String payloadJson = objectMapper.writeValueAsString(Map.of(
                    "eventId", eventId,
                    "userId", userId,
                    "amount", amount,
                    "remainingBalance", wallet.getBalance(),
                    "timestamp", Instant.now().toString()
            ));

            // Written in the EXACT SAME PostgreSQL ACID transaction as wallet deduction
            OutboxEvent outboxEvent = new OutboxEvent(
                    "wallet",
                    userId,
                    "BALANCE_DEDUCTED",
                    payloadJson
            );
            outboxEventRepository.save(outboxEvent);
            log.info("[Transactional Outbox] Atomically saved deduction & outbox event {} for user {}", eventId, userId);
            return eventId;
        } catch (JsonProcessingException e) {
            throw new RuntimeException("Failed to serialize outbox payload", e);
        }
    }

    // ==========================================
    // 5. IDEMPOTENT CONSUMER + TRANSACTIONAL OUTBOX (Effectively-Once Guarantee)
    // ==========================================
    @Transactional(isolation = Isolation.READ_COMMITTED)
    public boolean processIdempotentReserve(String paymentId, String userId, BigDecimal amount) {
        String idempotencyKey = paymentId + ":RESERVE_BALANCE";
        if (processedEventRepository.existsById(idempotencyKey)) {
            log.warn("[IDEMPOTENCY GUARD] Duplicate RESERVE_BALANCE ignored for key: {}", idempotencyKey);
            return false; // Already processed!
        }

        Wallet wallet = walletRepository.findByUserIdWithPessimisticLock(userId)
                .orElseThrow(() -> new IllegalArgumentException("Wallet not found for user: " + userId));

        if (wallet.getBalance().compareTo(amount) < 0) {
            throw new IllegalStateException("Insufficient balance. Current: " + wallet.getBalance() + ", Requested: " + amount);
        }

        wallet.setBalance(wallet.getBalance().subtract(amount));
        walletRepository.save(wallet);
        processedEventRepository.saveAndFlush(new ProcessedEvent(idempotencyKey, paymentId, "RESERVE_BALANCE"));

        try {
            String payloadJson = objectMapper.writeValueAsString(Map.of(
                    "paymentId", paymentId,
                    "userId", userId,
                    "amount", amount,
                    "remainingBalance", wallet.getBalance(),
                    "timestamp", Instant.now().toString()
            ));
            outboxEventRepository.save(new OutboxEvent("wallet", userId, "BALANCE_RESERVED", payloadJson));
        } catch (JsonProcessingException e) {
            throw new RuntimeException("Failed to serialize outbox payload", e);
        }
        return true;
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public boolean processIdempotentRefund(String paymentId, String userId, BigDecimal amount) {
        String idempotencyKey = paymentId + ":REFUND_BALANCE";
        if (processedEventRepository.existsById(idempotencyKey)) {
            log.warn("[IDEMPOTENCY GUARD] Duplicate REFUND_BALANCE ignored for key: {}", idempotencyKey);
            return false; // Already refunded!
        }

        Wallet wallet = walletRepository.findByUserIdWithPessimisticLock(userId)
                .orElseThrow(() -> new IllegalArgumentException("Wallet not found for user: " + userId));

        wallet.setBalance(wallet.getBalance().add(amount));
        walletRepository.save(wallet);
        processedEventRepository.saveAndFlush(new ProcessedEvent(idempotencyKey, paymentId, "REFUND_BALANCE"));

        try {
            String payloadJson = objectMapper.writeValueAsString(Map.of(
                    "paymentId", paymentId,
                    "userId", userId,
                    "amount", amount,
                    "remainingBalance", wallet.getBalance(),
                    "timestamp", Instant.now().toString()
            ));
            outboxEventRepository.save(new OutboxEvent("wallet", userId, "BALANCE_REFUNDED", payloadJson));
        } catch (JsonProcessingException e) {
            throw new RuntimeException("Failed to serialize outbox payload", e);
        }
        return true;
    }
}
