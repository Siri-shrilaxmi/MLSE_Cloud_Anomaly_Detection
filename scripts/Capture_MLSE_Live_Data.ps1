param(
    [int]$DurationSeconds = 180,
    [int]$IntervalSeconds = 10,
    [string]$ApiUrl = 'http://127.0.0.1:8000',
    [string]$Namespace = 'default'
)
$ErrorActionPreference = 'Continue'
if ($DurationSeconds -lt 60) { Write-Error 'Capture duration must be at least 60 seconds.'; exit 2 }
if ($IntervalSeconds -lt 3) { Write-Error 'Interval must be at least 3 seconds.'; exit 2 }
if (-not (Get-Command kubectl -ErrorAction SilentlyContinue)) { Write-Error 'kubectl is not on PATH.'; exit 2 }
$stamp = Get-Date -Format 'yyyyMMdd_HHmmss'
$root = Join-Path (Get-Location) "mlse_live_capture_$stamp"
$dirs = @('cadvisor','network_counters','runtime_state','logs','metadata')
foreach ($d in $dirs) { New-Item -ItemType Directory -Path (Join-Path $root $d) -Force | Out-Null }
$services = @('adservice','cartservice','checkoutservice','currencyservice','emailservice','frontend','paymentservice','productcatalogservice','recommendationservice','shippingservice')
$context = (& kubectl config current-context 2>&1 | Out-String).Trim()
$context | Set-Content (Join-Path $root 'metadata\kubectl_context.txt')
(& kubectl get nodes -o json 2>&1 | Out-String) | Set-Content (Join-Path $root 'metadata\nodes.json')
(& kubectl get pods -n $Namespace -o json 2>&1 | Out-String) | Set-Content (Join-Path $root 'metadata\pods_start.json')
(& kubectl get svc -n $Namespace -o json 2>&1 | Out-String) | Set-Content (Join-Path $root 'metadata\services.json')
(& kubectl get deploy -n $Namespace -o json 2>&1 | Out-String) | Set-Content (Join-Path $root 'metadata\deployments.json')
try { (Invoke-RestMethod "$ApiUrl/api/health" -TimeoutSec 8 | ConvertTo-Json -Depth 20) | Set-Content (Join-Path $root 'metadata\mlse_health_initial.json') } catch { $_ | Out-String | Set-Content (Join-Path $root 'metadata\mlse_health_initial_error.txt') }
$node = ((& kubectl get nodes -o jsonpath='{.items[0].metadata.name}' 2>&1 | Out-String).Trim())
if (-not $node) { Write-Error 'Could not identify Kubernetes node.'; exit 3 }
$cadvisorUrl = "/api/v1/nodes/$node/proxy/metrics/cadvisor"
$endAt = (Get-Date).AddSeconds($DurationSeconds)
$index = 0
while ((Get-Date) -lt $endAt) {
    $now = (Get-Date).ToUniversalTime().ToString('o')
    $tag = '{0:D4}_{1}' -f $index,(Get-Date -Format 'yyyyMMdd_HHmmss')
    try {
        $metrics = (& kubectl get --raw $cadvisorUrl 2>&1 | Out-String)
        $metrics | Set-Content (Join-Path $root "cadvisor\$tag.prom")
    } catch { $_ | Out-String | Set-Content (Join-Path $root "cadvisor\$tag.error.txt") }
    try {
        $podObj = (kubectl get pods -n $Namespace -o json | ConvertFrom-Json)
        $counterRows = @()
        foreach ($p in $podObj.items) {
            $app = $p.metadata.labels.app
            $podName = $p.metadata.name
            if ($services -contains $app -and $p.status.phase -eq 'Running' -and ($p.spec.containers.name -contains 'mlse-netprobe')) {
                $cmd = 'cat /sys/class/net/eth0/statistics/rx_bytes; cat /sys/class/net/eth0/statistics/tx_bytes'
                $out = (& kubectl exec -n $Namespace $podName -c mlse-netprobe -- sh -c $cmd 2>&1 | Out-String).Trim()
                $lines = @($out -split "`r?`n")
                $rx = $null; $tx = $null
                if ($lines.Count -ge 2) { try { $rx = [long]$lines[0]; $tx = [long]$lines[1] } catch {} }
                $counterRows += [pscustomobject]@{timestamp_utc=$now; service=$app; pod=$podName; phase=$p.status.phase; rx_bytes=$rx; tx_bytes=$tx; raw_output=$out}
            }
        }
        $counterRows | ConvertTo-Json -Depth 8 | Set-Content (Join-Path $root "network_counters\$tag.json")
    } catch { $_ | Out-String | Set-Content (Join-Path $root "network_counters\$tag.error.txt") }
    try {
        $state = Invoke-RestMethod "$ApiUrl/api/state" -TimeoutSec 8
        $state | ConvertTo-Json -Depth 60 | Set-Content (Join-Path $root "runtime_state\$tag.json")
    } catch { $_ | Out-String | Set-Content (Join-Path $root "runtime_state\$tag.error.txt") }
    $index++
    Start-Sleep -Seconds $IntervalSeconds
}
# Collect logs once at the end, covering the capture window plus a little margin.
$since = "${DurationSeconds}s"
foreach ($service in @('frontend','cartservice','checkoutservice')) {
    $pods = (& kubectl get pods -n $Namespace -l "app=$service" -o jsonpath='{.items[*].metadata.name}' 2>&1 | Out-String).Trim() -split '\s+'
    foreach ($pod in $pods) {
        if (-not $pod) { continue }
        foreach ($container in @('server')) {
            $safe = "$service`_$pod`_$container" -replace '[^A-Za-z0-9_.-]','_'
            (& kubectl logs -n $Namespace $pod -c $container --since=$since --timestamps 2>&1 | Out-String) | Set-Content (Join-Path $root "logs\$safe.log")
        }
    }
}
try { (Invoke-RestMethod "$ApiUrl/api/health" -TimeoutSec 8 | ConvertTo-Json -Depth 20) | Set-Content (Join-Path $root 'metadata\mlse_health_final.json') } catch { $_ | Out-String | Set-Content (Join-Path $root 'metadata\mlse_health_final_error.txt') }
$manifest = [pscustomobject]@{capture_start_local=$stamp; capture_end_utc=(Get-Date).ToUniversalTime().ToString('o'); duration_seconds=$DurationSeconds; interval_seconds=$IntervalSeconds; namespace=$Namespace; node=$node; context=$context; api_url=$ApiUrl; service_list=$services}
$manifest | ConvertTo-Json -Depth 8 | Set-Content (Join-Path $root 'metadata\capture_manifest.json')
$zipPath = "$root.zip"
Compress-Archive -Path "$root\*" -DestinationPath $zipPath -Force
Write-Host "CAPTURE COMPLETE. Folder: $root" -ForegroundColor Green
Write-Host "ZIP: $zipPath" -ForegroundColor Green
Write-Host 'Please upload the ZIP here. Do not run anomaly injection during this benign capture.' -ForegroundColor Yellow
