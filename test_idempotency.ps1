Write-Host "=== 1. Initial balance of user-5 (Should be 10,000.00) ==="
Invoke-RestMethod -Uri "http://localhost:8080/api/wallets/user-5" | ConvertTo-Json

$duplicateMsg = '{"command":"RESERVE_BALANCE","paymentId":"pay-dup-test-001","userId":"user-5","amount":150.00,"simulateFailure":false}'

Write-Host "`n=== 2. Sending the EXACT SAME Kafka message 3 TIMES (Simulating At-Least-Once Duplicate Delivery) ==="
$payload = "$duplicateMsg`n$duplicateMsg`n$duplicateMsg"
$payload | docker exec -i financial-kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic wallet-commands

Start-Sleep -Seconds 3

Write-Host "`n=== 3. Final balance of user-5 (MUST be 9,850.00 — deducted ONLY ONCE!) ==="
Invoke-RestMethod -Uri "http://localhost:8080/api/wallets/user-5" | ConvertTo-Json

Write-Host "`n=== 4. Checking processed_events table in PostgreSQL ==="
docker exec financial-postgres psql -U postgres -d financial_db -c "SELECT * FROM processed_events ORDER BY processed_at DESC LIMIT 5;"

Write-Host "`n=== 5. Checking Idempotency Guard logs on both wallet-service nodes ==="
docker logs --tail 10 wallet-service-1 | Select-String "IDEMPOTENCY|Duplicate|Reserved"
docker logs --tail 10 wallet-service-2 | Select-String "IDEMPOTENCY|Duplicate|Reserved"
