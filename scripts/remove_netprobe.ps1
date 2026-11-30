$ErrorActionPreference = 'Stop'
$services = @('adservice','cartservice','checkoutservice','currencyservice','emailservice','frontend','paymentservice','productcatalogservice','recommendationservice','shippingservice')
foreach ($svc in $services) {
  $dep = kubectl get deployment $svc -n default -o json | ConvertFrom-Json
  $containers = @($dep.spec.template.spec.containers)
  $idx = -1
  for ($i=0; $i -lt $containers.Count; $i++) { if ($containers[$i].name -eq 'mlse-netprobe') { $idx=$i; break } }
  if ($idx -lt 0) { Write-Host "$svc: no mlse-netprobe container"; continue }
  $patch = @(@{ op='remove'; path="/spec/template/spec/containers/$idx" }) | ConvertTo-Json -Depth 5 -Compress
  Write-Host "Removing mlse-netprobe from $svc at index $idx"
  kubectl patch deployment $svc -n default --type json -p $patch
  if ($LASTEXITCODE -ne 0) { throw "Removal failed for $svc" }
}
