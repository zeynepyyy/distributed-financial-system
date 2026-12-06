package com.financial.system.wallet.controller;

import com.financial.system.wallet.entity.Wallet;
import com.financial.system.wallet.repository.WalletRepository;
import com.financial.system.wallet.service.WalletLockService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;
import java.util.Map;

@RestController
@RequestMapping("/api/wallets")
public class WalletController {

    private final WalletLockService walletLockService;
    private final WalletRepository walletRepository;

    public WalletController(WalletLockService walletLockService, WalletRepository walletRepository) {
        this.walletLockService = walletLockService;
        this.walletRepository = walletRepository;
    }

    @GetMapping("/{userId}")
    public ResponseEntity<?> getWallet(@PathVariable String userId) {
        return walletRepository.findByUserId(userId)
                .map(w -> ResponseEntity.ok(Map.of(
                        "userId", w.getUserId(),
                        "balance", w.getBalance(),
                        "version", w.getVersion(),
                        "updatedAt", w.getUpdatedAt()
                )))
                .orElse(ResponseEntity.notFound().build());
    }

    @PostMapping("/{userId}/deduct/optimistic")
    public ResponseEntity<?> deductOptimistic(
            @PathVariable String userId,
            @RequestParam BigDecimal amount,
            @RequestParam(defaultValue = "5") int maxRetries) {
        boolean success = walletLockService.deductWithOptimisticLock(userId, amount, maxRetries);
        return ResponseEntity.ok(Map.of("success", success, "strategy", "OPTIMISTIC"));
    }

    @PostMapping("/{userId}/deduct/pessimistic")
    public ResponseEntity<?> deductPessimistic(
            @PathVariable String userId,
            @RequestParam BigDecimal amount) {
        boolean success = walletLockService.deductWithPessimisticLock(userId, amount);
        return ResponseEntity.ok(Map.of("success", success, "strategy", "PESSIMISTIC"));
    }

    @PostMapping("/{userId}/deduct/redis")
    public ResponseEntity<?> deductRedis(
            @PathVariable String userId,
            @RequestParam BigDecimal amount) {
        boolean success = walletLockService.deductWithRedisLock(userId, amount);
        return ResponseEntity.ok(Map.of("success", success, "strategy", "REDIS_DISTRIBUTED_LOCK"));
    }

    @PostMapping("/{userId}/deduct/outbox")
    public ResponseEntity<?> deductWithOutbox(
            @PathVariable String userId,
            @RequestParam BigDecimal amount) {
        String eventId = walletLockService.deductWithTransactionalOutbox(userId, amount);
        return ResponseEntity.ok(Map.of(
                "success", true,
                "strategy", "PESSIMISTIC_WITH_TRANSACTIONAL_OUTBOX_CDC",
                "eventId", eventId
        ));
    }
}
