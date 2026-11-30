$ErrorActionPreference = 'Stop'
$services = @('adservice','cartservice','checkoutservice','currencyservice','emailservice','frontend','paymentservice','productcatalogservice','recommendationservice','shippingservice')

# Patch every deployment first. Waiting only after all patches avoids serial rollouts.
foreach ($svc in $services) {
  kubectl get deployment $svc -n default *> $null
  if ($LASTEXITCODE -ne 0) {
    Write-Warning "Deployment not found: $svc; cannot install its network probe"
    continue
  }

  $depJson = kubectl get deployment $svc -n default -o json
  if ($LASTEXITCODE -ne 0 -or -not $depJson) { throw "Unable to read deployment: $svc" }
  $dep = $depJson | ConvertFrom-Json
  $existing = @($dep.spec.template.spec.containers | Where-Object { $_.name -eq 'mlse-netprobe' })
  if ($existing.Count -gt 0) {
    Write-Host "$svc already has mlse-netprobe; ensuring the desired sidecar configuration"
  } else {
    Write-Host "$svc is missing mlse-netprobe; adding it"
  }

  $patchObject = @{
    spec = @{
      template = @{
        spec = @{
          containers = @(
            @{
              name = 'mlse-netprobe'
              image = 'busybox:1.36'
              imagePullPolicy = 'IfNotPresent'
              command = @('/bin/sh','-c','sleep 36000')
              resources = @{ requests = @{ cpu='5m'; memory='8Mi' }; limits = @{ cpu='1000m'; memory='32Mi' } }
              securityContext = @{ allowPrivilegeEscalation=$false; capabilities=@{ drop=@('ALL') }; runAsNonRoot=$true; runAsUser=1000 }
            }
          )
        }
      }
    }
  }
  $patchJson = $patchObject | ConvertTo-Json -Depth 20 -Compress
  $patchFile = Join-Path $env:TEMP ("mlse-netprobe-patch-{0}.json" -f $svc)
  [System.IO.File]::WriteAllText($patchFile, $patchJson, (New-Object System.Text.UTF8Encoding($false)))
  try {
    kubectl patch deployment $svc -n default --type strategic --patch-file $patchFile
    if ($LASTEXITCODE -ne 0) { throw "Patch failed for $svc (kubectl exit code $LASTEXITCODE)" }
  }
  finally {
    Remove-Item $patchFile -ErrorAction SilentlyContinue
  }
}

Write-Host "`nWaiting for deployment rollouts..."
foreach ($svc in $services) {
  kubectl get deployment $svc -n default *> $null
  if ($LASTEXITCODE -ne 0) { continue }
  Write-Host "Waiting for $svc ..."
  kubectl rollout status "deployment/$svc" -n default --timeout=120s
  if ($LASTEXITCODE -ne 0) { Write-Warning "Rollout not complete for $svc; check: kubectl describe deployment $svc -n default" }
}

Write-Host "`nChecking Ready network probe sidecars..."
$podsJson = kubectl get pods -n default -o json
if ($LASTEXITCODE -ne 0) { throw "Unable to list pods" }
$pods = ($podsJson | ConvertFrom-Json).items
$ready = @{}
foreach ($svc in $services) {
  $ready[$svc] = @($pods | Where-Object {
    $_.metadata.labels.app -eq $svc -and
    $_.status.phase -eq 'Running' -and
    ($_.status.conditions | Where-Object { $_.type -eq 'Ready' -and $_.status -eq 'True' }) -and
    ($_.status.containerStatuses | Where-Object { $_.name -eq 'mlse-netprobe' -and $_.ready -eq $true })
  }).Count -gt 0
}
foreach ($svc in $services) {
  if ($ready[$svc]) { Write-Host "[READY] $svc" -ForegroundColor Green }
  else { Write-Warning "[NOT READY] $svc - inspect its pod with: kubectl get pods -n default -l app=$svc" }
}
$missing = @($services | Where-Object { -not $ready[$_] })
if ($missing.Count -gt 0) {
  throw "Network probe sidecars are not Ready for: $($missing -join ', '). See pod events/logs before running the injector."
}
Write-Host "`nAll ten service network probes are Ready."
