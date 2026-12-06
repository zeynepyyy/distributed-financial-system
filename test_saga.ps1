Write-Host "==================================================="
Write-Host "TEST 1: SUCCESSFUL SAGA PAYMENT"
Write-Host "==================================================="
$res1 = Invoke-RestMethod -Method Post -Uri "http://localhost:8082/api/payments?userId=user-1&amount=100.00&simulateFailure=false"
$res1 | ConvertTo-Json
$payId1 = $res1.paymentId

Start-Sleep -Seconds 2

Write-Host "`nChecking Payment 1 Status:"
Invoke-RestMethod -Uri "http://localhost:8082/api/payments/$payId1" | ConvertTo-Json

Write-Host "`nChecking user-1 Wallet Balance (Initial 10,000 - 100 = 9,900):"
Invoke-RestMethod -Uri "http://localhost:8081/api/wallets/user-1" | ConvertTo-Json

Write-Host "`n==================================================="
Write-Host "TEST 2: SAGA COMPENSATING TRANSACTION (FAILURE & REFUND)"
Write-Host "==================================================="
$res2 = Invoke-RestMethod -Method Post -Uri "http://localhost:8082/api/payments?userId=user-2&amount=200.00&simulateFailure=true"
$res2 | ConvertTo-Json
$payId2 = $res2.paymentId

Start-Sleep -Seconds 2

Write-Host "`nChecking Payment 2 Status (Should be COMPENSATED):"
Invoke-RestMethod -Uri "http://localhost:8082/api/payments/$payId2" | ConvertTo-Json

Write-Host "`nChecking user-2 Wallet Balance (Should be fully REFUNDED to 10,000.00):"
Invoke-RestMethod -Uri "http://localhost:8081/api/wallets/user-2" | ConvertTo-Json
