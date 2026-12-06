# Yüksek Eşzamanlı Dağıtık Finansal Sistemlerde Başarım Analizi (TÜBİTAK 2209)

Bu proje; mikroservis mimarilerinde **Dual-Write** ve **Eşzamanlı Çift Harcama (Race Condition / Double Spending)** problemlerini çözmek, **Saga Orkestrasyonu**, **Debezium WAL CDC destekli Transactional Outbox** ve **Dağıtık Kilit Mekanizmalarının** (**JPA Optimistic, PostgreSQL Pessimistic, Redis Redlock**) başarım sınırlarını deneysel olarak kıyaslamak amacıyla geliştirilmiştir.

---

## Mimari Bileşenler

* `infrastructure/`:
  * `docker-compose.yml`: PostgreSQL 16 (Logical WAL CDC), Apache Kafka 3.7 (KRaft), Debezium Connect 2.6, Redis 7.2, Prometheus ve Grafana altyapısı.
  * `debezium/register-outbox-connector.json`: PostgreSQL WAL (`pgoutput`) üzerinden `outbox_events` tablosunu Kafka'ya (`outbox.event.wallet`) aktaran EventRouter konnektörü.
  * `grafana/provisioning/`: Otomatik tanımlı Prometheus veri kaynağı ve **"Finansal Sistem Başarım ve Kilit Analiz Paneli"** dashboard'u.
  * `init-scripts/init.sql`: Veritabanı şeması (`wallets`, `wallet_transactions`, `outbox_events`) ve 1.001 hazır test hesabı.
* `wallet-service/` *(Java 21 & Spring Boot 3 — Port 8081)*:
  * **JPA Optimistic Locking (`@Version` + Exponential Backoff Retry)**
  * **PostgreSQL Pessimistic Locking (`SELECT ... FOR UPDATE` + Lock Timeout)**
  * **Redis Dağıtık Kilit (Redisson + Watchdog)**
  * **Transactional Outbox (Atomik Bakiye Düşümü + Outbox Event Kaydı)**
  * Kafka Saga komut dinleyicisi (`RESERVE_BALANCE`, `REFUND_BALANCE`)
* `payment-orchestrator/` *(Java 21 & Spring Boot 3 — Port 8082)*:
  * Kafka tabanlı **Saga Orkestrasyonu Durum Makinesi** (`PENDING -> BALANCE_RESERVED -> COMPLETED / COMPENSATING -> COMPENSATED`)
  * Otomatik Hata Telafi (**Compensating Transaction**) akışı
* `benchmark-tests/`:
  * `k6-high-contention.js`: Tek bir hedef hesaba eşzamanlı yük testi
  * `k6-low-contention.js`: 1.000 hesaba dağıtık eşzamanlı yük testi

---

## Hızlı Başlangıç

### 1. Altyapıyı Başlatma
```bash
cd infrastructure
docker-compose up -d
```

### 2. Mikroservisleri Derleme ve Çalıştırma
```bash
docker build -t financial-wallet-service:latest ./wallet-service
docker build -t financial-payment-orchestrator:latest ./payment-orchestrator
```

### 3. Debezium CDC Outbox Konnektörünü Kaydetme ve Test Etme
```powershell
.\test_debezium_outbox.ps1
```

### 4. Saga Orkestrasyonu ve Hata Telafi Testi
```powershell
.\test_saga.ps1
```

### 5. İzleme Panelleri
* **Grafana:** `http://localhost:3000` (`admin` / `admin`)
* **Prometheus:** `http://localhost:9090`
* **Debezium Connect API:** `http://localhost:8083/connectors`
