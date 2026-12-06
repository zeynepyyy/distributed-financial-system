Write-Host "=== 1. Starting updated wallet-service & payment-orchestrator ==="
docker stop financial-wallet-service 2>$null
docker rm financial-wallet-service 2>$null
docker run -d --name financial-wallet-service --network infrastructure_financial-net -p 8081:8081 `
  -e SPRING_DATASOURCE_URL=jdbc:postgresql://financial-postgres:5432/financial_db `
  -e SPRING_DATA_REDIS_HOST=financial-redis `
  -e SPRING_KAFKA_BOOTSTRAP_SERVERS=financial-kafka:29092 `
  financial-wallet-service:latest

docker start financial-payment-orchestrator 2>$null
if ($LASTEXITCODE -ne 0) {
  docker run -d --name financial-payment-orchestrator --network infrastructure_financial-net -p 8082:8082 `
    -e SPRING_DATASOURCE_URL=jdbc:postgresql://financial-postgres:5432/financial_db `
    -e SPRING_KAFKA_BOOTSTRAP_SERVERS=financial-kafka:29092 `
    financial-payment-orchestrator:latest
}

Write-Host "`n=== 2. Waiting for Debezium Connect REST API (port 8083) ==="
$ready = $false
for ($i = 1; $i -le 30; $i++) {
  try {
    $resp = Invoke-RestMethod -Uri "http://localhost:8083/connectors" -TimeoutSec 2
    $ready = $true
    Write-Host "Debezium Connect is READY! (Attempt $i)"
    break
  } catch {
    Write-Host "Waiting for Debezium Connect... ($i/30)"
    Start-Sleep -Seconds 2
  }
}

if (-not $ready) {
  Write-Host "ERROR: Debezium Connect did not become ready in time!"
  docker logs --tail 25 financial-debezium
  exit 1
}

Write-Host "`n=== 3. Registering PostgreSQL WAL Outbox Connector ==="
$connectorJson = Get-Content -Raw -Path "C:\Users\VİCTUS\.gemini\antigravity\scratch\distributed-financial-system\infrastructure\debezium\register-outbox-connector.json"
try {
  Invoke-RestMethod -Method Post -Uri "http://localhost:8083/connectors" -ContentType "application/json" -Body $connectorJson | ConvertTo-Json -Depth 5
} catch {
  Write-Host "Connector may already exist, checking status..."
}

Start-Sleep -Seconds 3
Write-Host "`n=== 4. Checking Connector Status ==="
Invoke-RestMethod -Uri "http://localhost:8083/connectors/financial-outbox-connector/status" | ConvertTo-Json -Depth 5

Write-Host "`n=== 5. Waiting for wallet-service (port 8081) ==="
for ($i = 1; $i -le 20; $i++) {
  try {
    $h = Invoke-RestMethod -Uri "http://localhost:8081/actuator/health" -TimeoutSec 2
    if ($h.status -eq "UP") {
      Write-Host "wallet-service is UP!"
      break
    }
  } catch {
    Start-Sleep -Seconds 2
  }
}

Write-Host "`n=== 6. Triggering Atomic Deduction + Transactional Outbox ==="
$deductRes = Invoke-RestMethod -Method Post -Uri "http://localhost:8081/api/wallets/user-3/deduct/outbox?amount=25.00"
$deductRes | ConvertTo-Json

Write-Host "`n=== 7. Checking outbox_events table in PostgreSQL ==="
docker exec financial-postgres psql -U postgres -d financial_db -c "SELECT id, aggregate_type, aggregate_id, event_type, payload FROM outbox_events ORDER BY id DESC LIMIT 3;"

Start-Sleep -Seconds 2
Write-Host "`n=== 8. Reading CDC Event directly from Kafka Topic (outbox.event.wallet) ==="
docker exec financial-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic outbox.event.wallet --from-beginning --max-messages 1 --timeout-ms 10000
