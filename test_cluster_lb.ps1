docker restart financial-prometheus | Out-Null
Start-Sleep -Seconds 4

Write-Host "=== 1. Round-Robin Load Balancing Proof (4 requests to Nginx :8080) ==="
for ($i = 1; $i -le 4; $i++) {
    $r = Invoke-WebRequest -Uri "http://localhost:8080/api/wallets/user-4" -UseBasicParsing
    Write-Host ("Req " + $i + " -> Served by Backend Node: " + $r.Headers["X-Upstream-Server"] + " | Status: " + $r.StatusCode)
}

Write-Host "`n=== 2. Prometheus Active Targets ==="
(Invoke-RestMethod -Uri "http://localhost:9090/api/v1/targets").data.activeTargets |
    Select-Object scrapePool, @{N="instance";E={$_.labels.instance}}, health |
    Format-Table -AutoSize

Write-Host "=== 3. Docker cgroups Resource Limits (MEM LIMIT) ==="
docker stats --no-stream --format "table {{.Name}}`t{{.CPUPerc}}`t{{.MemUsage}}" wallet-service-1 wallet-service-2 financial-load-balancer financial-postgres financial-redis
