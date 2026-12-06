package com.financial.system.wallet.repository;

import com.financial.system.wallet.entity.Wallet;
import jakarta.persistence.LockModeType;
import jakarta.persistence.QueryHint;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.jpa.repository.QueryHints;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.util.Optional;

@Repository
public interface WalletRepository extends JpaRepository<Wallet, Long> {

    // Standard lookup (Optimistic Locking via @Version, or Redis Distributed Lock)
    Optional<Wallet> findByUserId(String userId);

    // PostgreSQL SELECT ... FOR UPDATE (Pessimistic Locking)
    // with 3-second lock timeout to gracefully prevent deadlocks
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @QueryHints({@QueryHint(name = "jakarta.persistence.lock.timeout", value = "3000")})
    @Query("SELECT w FROM Wallet w WHERE w.userId = :userId")
    Optional<Wallet> findByUserIdWithPessimisticLock(@Param("userId") String userId);
}
