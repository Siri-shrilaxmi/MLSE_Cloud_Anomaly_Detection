# MLSE Fresh Live Integration (Online Boutique / Minikube)

A corrected live integration using the supplied training scripts, feature builders, and existing trained model artifacts as the feature/model contract authority. The original training weights are preserved; this release does not retrain or replace them.

**Current injector/runtime behavior:** see “Continuous randomized demonstration injector (v15+)” below. The later v8–v13 sections are historical release notes and do not describe the current injector.

## Scope

- No Istio, Prometheus, or Prometheus server.
- Kubernetes collection is through `kubectl` and the node cAdvisor API.
- Network RX/TX is collected from a lightweight `mlse-netprobe` sidecar sharing each Online Boutique pod network namespace.
- All ten Online Boutique services are collected for infrastructure and network layers.
- Layer 3 application log/session correlation is limited to `frontend`, `cartservice`, and `checkoutservice`, matching the supplied builder/training scripts.
- Four dashboard views: main backed app alerts, infrastructure graph, network graph, and all Layer 3 Model 2 flags.
- Final anomaly flags are Model 2-confirmed only; Model 1 remains an internal screening gate. A Model 1-negative service is shown green, not gray.

## Included trained artifacts

The archive includes L1 HGB/LSTM and scaler, L2 RF/GraphSAGE and scaler, and the matching L3 HGB/TinyBERT experiment outputs. L3 HGB and TinyBERT artifacts are from the same experiment. Runtime validates the feature/schema/experiment contracts and refuses incompatible artifacts. Training scripts and source datasets remain available for optional reproducibility/retraining; do not rerun training unless you intend to replace the included weights.

## Install/verify Minikube

```powershell
minikube status
kubectl get nodes
kubectl get pods -n default
```

Do not delete/reset your cluster.

## Install the network probe sidecar

Run after reviewing the deployment patch. It adds or updates a BusyBox sidecar on each of the ten service deployments, with a bounded 1-CPU maximum and 32Mi memory limit. This is required for the tested `eth0` counter collection path.

```powershell
.\scripts\install_netprobe.ps1
kubectl get pods -n default
```

Sidecars use shared pod network namespace and read eth0 RX/TX counters. The collector waits for a stable baseline, detects pod changes/counter resets, and skips incomplete graph snapshots instead of filling missing rates with fake zeros.

To remove the sidecar later, inspect your deployments first, then:

```powershell
.\scripts\remove_netprobe.ps1
```

## Retrain models from the source scripts (recommended)

The currently trained model artifacts are included and are loaded by `start.ps1`; **do not run these training commands unless you intentionally want to replace the included weights**. The scripts and source datasets are retained for reproducibility/retraining. Run each command from the project folder only when retraining is intended.

### Layer 1 (RE2-OB)

```powershell
python mlse/layer1_infrastructure/scripts/build_layer1_features.py
python mlse/layer1_infrastructure/scripts/train_layer1_sentry.py
python mlse/layer1_infrastructure/scripts/train_layer1_lstm.py
```

### Layer 2 (RE2-OB)

```powershell
python mlse/layer2_infrastructure/scripts/build_layer2_features.py
python mlse/layer2_infrastructure/scripts/train_layer2_random_forest.py
python mlse/layer2_infrastructure/scripts/train_layer2_graphsage.py
```

The supplied 58-feature manifest, trained service identity names, and 14 directed edges are preserved. The Layer 2 feature builder requires `torch-geometric`, included in `requirements.txt`. The original ZIP did not contain the feature-builder's default topology JSON; the included `mlse/live_integration_v2/config/re2ob_topology.json` was reconstructed directly from the supplied feature manifest (same ten service names and fourteen edge records). `frontend` in Kubernetes maps to trained `frontendservice`.

### Layer 3 (self-built Online Boutique dataset)

Layer 3 is self-built; do not substitute RE2-OB. The archive includes prior session CSVs. If retraining from a new collection, collect/build the dataset first using the original dataset builder. Train both L3 models using the same CSV to ensure same-experiment artifacts:

```powershell
$csv = "mlse/layer3_infrastructure/layer3_data/processed/tinybert_experiment_20261109T153242Z/tinybert_session_sequences.csv"
python mlse/layer3_infrastructure/scripts/train_layer3.py --input $csv
python mlse/layer3_infrastructure/scripts/train_layer3_2.py --input $csv
```

The example CSV is one of the included prior experiments; choose the newest valid session dataset if you want to retrain on different data. The TinyBERT trainer may download its base model if no local base checkpoint is supplied.

## Start the live dashboard

```powershell
.\start.ps1
```

Open `http://127.0.0.1:8000`.

The browser polls the live state API every 2 seconds without manual page refresh. Backend collector defaults to 1 second (`MLSE_POLL_SECONDS` can override it). The three layer collectors run concurrently; per-pod L2 counter reads and L3 log reads are parallelized to reduce time-to-first-inference. It polls:

- Layer 1: cAdvisor CPU user/system cumulative counters and memory usage/RSS/working set. CPU rates are counter deltas/time. Counter resets and pod replacement clear baselines.
- Layer 2: per-pod network sidecar RX/TX cumulative counters; rate deltas; rolling/previous features; synchronized ten-service graph features. Model 2 scores only Model 1-gated services, using full graph context.
- Layer 3: allowlisted frontend JSON log events and UUID-correlated cart/checkout log events. Sessions are aggregated, passed to Model 1 HGB, and only HGB-flagged sessions are sent to TinyBERT Model 2.

### Dashboard logic

1. **Main**: Layer 3 Model 2 flagged session only if a corresponding Layer 1 Model 2 and/or Layer 2 Model 2 service flag falls within the session time window (±12 seconds) and the service is observed in the session.
2. **Infrastructure**: graph node state from Layer 1 Model 2 LSTM only. Model 1 results are not shown.
3. **Network**: graph node state from Layer 2 Model 2 GraphSAGE only, plus a separate list of cross-layer-backed Layer 3 application alerts (also shown on Main). Model 1 results are not shown.
4. **Application**: every Layer 3 Model 2 flagged session, backed or unbacked.

Graph state follows the cascade correctly: **green** when Model 1 screens a node as safe, or when Model 1 flags it and Model 2 confirms it is safe; **red** only when Model 2 confirms an anomaly; **gray** when telemetry is missing/stale or a Model 1-positive node is still waiting for enough real Model 2 input. Model 2 is a confirmation stage, not a prerequisite for a safe/green node. Historical Model 2 flags remain in the alert history, but node color reflects the latest fresh decision.

## Continuous randomized demonstration injector (v15+)

Run from the project root after starting Online Boutique and the MLSE dashboard:

```powershell
python scripts/inject_random_anomalies.py --url http://127.0.0.1:8080
```

The injector has no rounds or fixed pattern count. It dispatches an initial L1+L2+L3 event immediately after preflight, then keeps scheduling randomized overlapping events every 2–3.5 seconds until `Ctrl+C`. Each stimulus window lasts 18 seconds by default, so later events overlap earlier L1/L2/L3 activity. Random combinations include L3-only, L1-only, L2-only, L1+L2, L3+L1, L3+L2, and L3+L1+L2. L3 anomaly types are independently randomized among rapid request bursts, path enumeration, and product scraping.

When an L3 session is combined with L1 and/or L2, the corresponding resource/network stimulus targets `frontend` and is dispatched concurrently with the L3 session so its log activity remains active while the L1/L2 stimulus starts. L1-only and L2-only events randomly target any of the ten trained services. Across the continuous run, all ten services remain eligible for both layers; there is no fixed three-service restriction.

The backend now defaults to a 1-second collection interval and collects L1, L2, and L3 inputs concurrently. L2 per-pod counter reads and L3 per-pod log reads are also parallelized. This is designed to make first inference attempts visible quickly (target: within about five seconds on a healthy, already-running Minikube cluster). Actual Model 2 alerts are not guaranteed within five seconds: collection latency, Kubernetes response time, feature availability, Model 1 gates, and model decisions still apply. An injected stimulus is never counted as a detection unless the model diagnostics/state contain the corresponding real verdict.

The injector verifies dashboard API/model readiness and resolves all ten Ready `mlse-netprobe` sidecars from a single Kubernetes pod-list request before starting. Defaults can be tuned with `--min-gap`, `--max-gap`, `--l3-window-seconds`, `--l1-cpu-duration`, `--l2-traffic-duration`, `--workers`, and `--poll-seconds`. Keep the dashboard server running while injecting.

Outputs:
- `logs/injection_ground_truth.jsonl`: event intent, target service, stimulus execution results, and stop summary.
- `logs/injection_diagnostics.jsonl`: timestamped API state and per-layer model diagnostics sampled every second.

Only actual L1 Model 2 LSTM and/or L2 Model 2 GraphSAGE flags can back an L3 session when the flagged service is present in that session and falls within the configured backing time window. Intended backing and successful stress commands are not proof of detection.

## Tests

```powershell
python -m unittest discover -s tests -v
```

The automated tests cover the feature contracts, synthetic adapter behavior, cascade gates, Layer 3 training feature extraction, and session sequence gap/SEP formatting. They do not prove full dataset parity, model inference, or Kubernetes end-to-end behavior. See `VERIFICATION_REPORT.md` for what was actually executed and what remains blocked.

## Known implementation validation boundaries

- The package includes the current trained model artifacts under the documented training-output paths; the runtime loads those artifacts and validates their feature/topology contracts. Do not retrain unless you intend to replace the existing weights.
- Model parity on live telemetry (especially cAdvisor pod-level memory/CPU series with the added probe sidecar) still requires live Minikube validation. cAdvisor may expose pod aggregate rows; if it does, sidecar overhead is part of those pod-level telemetry values.
- The dashboard, model loaders, feature adapters, and collectors are provided; this build has not been executed against your Minikube cluster in this environment.
- Layer 3 anomaly pattern traffic is generated through frontend. The randomized scope is experimental intent; actual cart/checkout correlation is measured from logs and may not occur for every path/pattern.
- A successful injection command confirms that the traffic/load was issued, not that a model must flag it. The trained model thresholds and cascade are intentionally unchanged; a negative result is a valid experiment outcome and must be assessed against synchronized telemetry and labels.
- Layer 2 graph snapshots are skipped unless all ten services have valid counter-baseline rates. Missing or replaced pod counters are not imputed.

## Corrective release: captured-feature parity and runtime diagnostics

This release adds the corrections based on the user's 3-minute Minikube capture:

- Layer 1 Model 2 scores from the available causal history and uses the source training script's earliest-observation left-padding to preserve the fixed 30-step LSTM input shape.
- Layer 3 health/readiness/liveness probes are excluded before they become sessions.
- TinyBERT inference reads `max_length` and `chunk_overlap` from the experiment metrics JSON used by the trained checkpoint.
- `/api/diagnostics` exposes current feature names/values and internal cascade state for debugging. The visual dashboards continue to consume final Model 2 flags only.
- Optional append-only JSONL audit: set `MLSE_FEATURE_AUDIT=1` before starting; the path can be overridden with `MLSE_AUDIT_PATH`. Raw L3 sequence text is not persisted by this audit.
- Historical Model 2 flags remain available for 30 minutes in the alert history; node color reflects the latest fresh decision and turns green after a new safe decision.

### Replay the real capture

Use your capture ZIP as a feature-parity regression test:

```powershell
python .\scripts\replay_capture_parity.py .\mlse_live_capture_YYYYMMDD_HHMMSS.zip --output .\capture_parity_report.json
```

The script replays raw cAdvisor and netprobe counter samples through the live feature builders and compares them to the original training feature builders. It returns a nonzero exit code if parity fails. This is feature parity only; it does not load models or validate prediction/dashboard behavior.

### Runtime diagnostics

Once started:

- Dashboard: `http://127.0.0.1:8000`
- State: `http://127.0.0.1:8000/api/state`
- Feature/gate diagnostics: `http://127.0.0.1:8000/api/diagnostics`
- Health: `http://127.0.0.1:8000/api/health`

The diagnostics endpoint is intended for engineering verification. It shows M1 gates/probabilities, but M1 is not used as a dashboard anomaly flag.

### Included model artifacts

The archive contains the trained L1 HGB/LSTM and scaler, L2 RF/GraphSAGE and scaler, and the matching L3 HGB/TinyBERT experiment artifacts. `start.ps1` checks the expected paths before starting; it does not retrain or replace any weights. If you move model files, preserve the strict feature/schema/experiment contracts expected by `runtime/models.py`.

## v8 corrective notes

v8 fixes strict JSON serialization for missing Layer 3 features, centralizes the green/red/gray cascade logic, and updates the browser graph to render only explicit healthy/flagged/unknown states. The injector preflights both MLSE APIs, balances L3-only and L3-correlated backing intent per round, adds independent L1/L2 stimuli on non-L3 services, repeats L3 activity during the stimulus window, samples diagnostics and dashboard state, and counts expected HTTP 404 path probes as delivered requests. See `CORRECTIVE_RELEASE_NOTES_v8.md` and `VERIFICATION_REPORT.md`.

L1 Model 2 now scores immediately from available history using the training script's left-padding rule. Default L1 CPU and L2 network backing windows are 45 seconds; the L3 anomaly activity window is 35 seconds. The injector now runs six random pattern slots per round by default with 2–5 second gaps.


## Dashboard 4 backing-state refresh correction

Dashboard 4 now receives the refreshed backing calculation for every retained L3 Model 2 alert. A session can appear as **UNBACKED / L3 ONLY** first and change to **BACKED** when a matching, time-correlated L1 Model 2 and/or L2 Model 2 service flag arrives. Dashboard 1 continues to show only backed L3 alerts.


## v9 injector scheduling update

The default six-pattern round balances three L3-only stimulus slots and three L3-correlated backing-intent slots. When all modes are enabled, the backed-intent slots include L1-only, L2-only, and both-layer backing. Every pattern also receives an independent L1 or L2 stimulus on a randomly selected eligible service from the full ten-service set. In six-pattern rounds, three independent L1 and three independent L2 stimuli target distinct eligible services where possible. These off-session service injections exercise the ten-service infrastructure/network models but cannot back the paired L3 session. Only time-correlated L1 Model 2 and/or L2 Model 2 flags for services observed in that L3 session count as backing. See `CORRECTIVE_RELEASE_NOTES_v9.md`.


## v10 dashboard and injection corrections

Dashboard 4 now reconciles its L3 session cards against Dashboard 1's authoritative backed-alert list by session ID on every refresh. If a session is present as backed on Dashboard 1, the same session card is rendered as BACKED on Dashboard 4. A non-empty backing-evidence list also renders as BACKED.

The injector now assigns one independent non-L3 L1/L2 stimulus to every pattern. The default six-pattern round therefore runs three CPU stimuli and three network stimuli, on six distinct randomly selected services from the seven services outside the L3 session producers. Probe sidecar coverage is checked on all ten services before any injection starts; during rollout, the injector chooses a running pod that already has the sidecar instead of accidentally selecting an older replica.


## Dashboard 4 state reconciliation (v11)

Dashboard 4 now receives an explicit union of all retained L3 Model-2 alerts and Dashboard 1's confirmed-backed alerts. Records are merged by normalized session ID; Dashboard 1's backed evidence is authoritative. This also preserves a backed record if the L3 list is stale or temporarily missing it. The root HTML response is sent with no-store headers and the dashboard script cache key is bumped so an older cached renderer cannot keep showing stale unbacked badges.


## v13 corrections

- Dashboard 4 now rebuilds its session list from current L3 alerts plus Dashboard 1 backed alerts on every API poll. Session IDs are normalized by trimming and case-folding; Dashboard 1's backed state and evidence override stale Dashboard 4 copies. The browser also applies the API's explicit backed-session ID set.
- Added a separate live Injection Activity panel. The injector atomically publishes workload state; the panel reports real L3/L1/L2 stimulus jobs without presenting them as model verdicts.
- Six L3 patterns run concurrently. The six-slot default guarantees a 3:3 split between L3-only and backed-intent, and covers L1-only, L2-only and both-layer intent.
- Each round then independently targets all ten services in L1 and all ten services in L2 (20 independent workloads), randomized across two concurrent waves. The 15-second separation protects the existing 12-second L3 backing window.
- L3-correlated stress targets frontend, the service guaranteed to appear in every generated L3 session. Independent service sweeps exercise all ten services without falsely backing unrelated sessions.
- No model weights, training scripts, feature contracts, thresholds, or L3 inference code were changed.
