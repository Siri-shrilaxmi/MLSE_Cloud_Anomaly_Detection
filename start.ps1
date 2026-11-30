$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot

# Fail before starting a misleading model_error dashboard when model artifacts are absent.
$required = @(
    'mlse\layer1_infrastructure\models\layer1_hgb.joblib',
    'mlse\layer1_infrastructure\models\layer1_lstm.pt',
    'mlse\layer1_infrastructure\models\layer1_lstm_scaler.joblib',
    'mlse\layer2_infrastructure\data\processed\layer2_service_rf_tuned.joblib',
    'mlse\layer2_infrastructure\data\processed\layer2_service_graphsage_tuned.pt',
    'mlse\layer2_infrastructure\data\processed\layer2_service_graphsage_tuned_scaler.joblib'
)
$missing = @($required | Where-Object { -not (Test-Path $_) })
$l3Root = 'mlse\layer3_infrastructure\layer3_data\processed\model_results'
$hasL3Hgb = Test-Path "$l3Root\*\layer3_hgb_session_pipeline.joblib"
$hasTinyBert = $false
if (Test-Path $l3Root) {
    $hasTinyBert = @(Get-ChildItem $l3Root -Directory | Where-Object { Test-Path (Join-Path $_.FullName 'tinybert_session_model\model') }).Count -gt 0
}
if (-not $hasL3Hgb) { $missing += 'Layer 3 HGB pipeline under model_results/<experiment>/' }
if (-not $hasTinyBert) { $missing += 'Layer 3 TinyBERT tokenizer/model under model_results/<experiment>/tinybert_session_model/model' }
if ($missing.Count -gt 0) {
    Write-Host 'MLSE cannot start: trained model artifacts are missing from the expected training-output paths.' -ForegroundColor Red
    $missing | ForEach-Object { Write-Host " - $_" -ForegroundColor Yellow }
    Write-Host 'Restore/copy the original trained artifacts into this release folder. This release intentionally does not invent or retrain models.'
    exit 1
}

if (-not (Test-Path '.venv')) { python -m venv .venv }
Write-Host "Starting MLSE Live dashboard at http://127.0.0.1:8000"
Write-Host "Diagnostics: http://127.0.0.1:8000/api/diagnostics"
Write-Host "Use Ctrl+C to stop. Optional input audit: set MLSE_FEATURE_AUDIT=1 before launch."
& .\.venv\Scripts\python.exe -m uvicorn runtime.app:app --host 127.0.0.1 --port 8000
