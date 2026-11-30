# MLSE — Multi-Layered Cloud Anomaly Detection

**A live, multi-layered cloud anomaly detection and monitoring system for microservice-based applications.**

MLSE is designed to detect, investigate, and present anomalies across infrastructure, service-network, and application layers. It combines machine learning models with live telemetry collection, service-level network monitoring, and application-log analysis to provide a layered view of cloud-system behaviour.

The system is designed to operate with a live Kubernetes-based microservice environment, enabling anomaly detection while an application is running.

## Key Features

- **Three-layer anomaly detection:** Analyses infrastructure, service-network, and application behaviour independently.
- **Live telemetry collection:** Collects metrics and application events from the running environment.
- **Machine learning inference:** Uses pre-trained models for anomaly detection across all three layers.
- **Network monitoring:** Uses Kubernetes sidecar network probes to collect service-level network telemetry.
- **Cascade-based detection:** Layer 2 and subsequent model stages follow their configured detection gates.
- **Anomaly injection:** Supports controlled anomaly injection for live demonstrations.
- **Interactive dashboard:** Presents detection results, service information, and system activity.
- **Cross-layer visibility:** Helps correlate observations across different layers of the application.

## System Architecture

MLSE consists of three detection layers.

### Layer 1 — Infrastructure Anomaly Detection

Monitors infrastructure-level resource behaviour, including:

- CPU utilisation
- Memory usage
- Resident memory
- Working-set memory
- Memory growth

**Models:** Histogram-based Gradient Boosting (HGB) and LSTM.

### Layer 2 — Service-Network Anomaly Detection

Analyses network behaviour between microservices using service-level network telemetry.

The layer uses network probes deployed alongside application services to collect the required network measurements.

**Models:** Random Forest and GraphSAGE.

### Layer 3 — Application Anomaly Detection

Analyses application-level events and logs to identify anomalous behaviour and support application-level investigation.

**Models:** Histogram-based Gradient Boosting and TinyBERT.

## Technology Stack

| Category | Technologies |
|---|---|
| Programming language | Python |
| Machine learning | Scikit-learn, PyTorch |
| Deep learning | LSTM, GraphSAGE, TinyBERT |
| Container orchestration | Kubernetes, Minikube |
| Microservice environment | Online Boutique |
| Network monitoring | Kubernetes sidecar probes |
| Frontend | HTML, CSS, JavaScript |
| Backend | Python |
| Data handling | Pandas, NumPy |
| Model persistence | Joblib, PyTorch |

## Repository Structure

```text
MLSE_Cloud_Anomaly_Detection/
│
├── mlse/
│   ├── layer1_infrastructure/
│   │   └── models/
│   │
│   ├── layer2_infrastructure/
│   │   └── data/
│   │       └── processed/
│   │
│   ├── layer3_infrastructure/
│   │   └── layer3_data/
│   │       └── processed/
│   │           └── model_results/
│   │
│   └── live_integration_v2/
│       ├── config/
│       └──
│
├── runtime/
│   ├── app.py
│   ├── audit.py
│   ├── collector.py
│   ├── contracts.py
│   ├── features.py
│   ├── models.py
│   ├── presentation.py
│   └── session_sequence.py
│
├── scripts/
│   ├── Capture_MLSE_Live_Data.ps1
│   ├── inject_random_anomalies.py
│   ├── install_netprobe.ps1
│   └── remove_netprobe.ps1
│
├── web/
│   ├── app.js
│   ├── index.html
│   └── style.css
│
├── start.ps1
├── requirements.txt
├── README.md
└── .gitignore
```

*The structure above highlights the primary application and deployment components. Model artifact filenames and supporting configuration files are maintained within their respective layer directories.*

## Prerequisites

Before running MLSE, ensure the following are available:

- Python 3.11
- Git
- Docker
- Minikube
- kubectl
- A running Kubernetes cluster
- Online Boutique microservice application deployed in the cluster

## Installation and Setup

### 1. Clone the repository

```bash
git clone <YOUR_GITHUB_REPOSITORY_URL>
cd MLSE_Cloud_Anomaly_Detection
```

### 2. Create a Python virtual environment

```powershell
python -m venv .venv
```

Activate it:

```powershell
.\.venv\Scripts\Activate.ps1
```

### 3. Install dependencies

```powershell
pip install -r requirements.txt
```

### 4. Start the Kubernetes environment

Ensure Minikube is running:

```powershell
minikube start
```

Verify cluster connectivity:

```powershell
kubectl get nodes
```

Ensure the Online Boutique services are deployed and running before starting live monitoring.

### 5. Install network probes

Deploy the network probe sidecars required by Layer 2:

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\install_netprobe.ps1
```

Verify the application pods:

```powershell
kubectl get pods -n default
```

The application service pods should have their network probe containers running and ready.

### 6. Start MLSE

Run the startup script:

```powershell
.\start.ps1
```

Follow the startup output to access the application dashboard.

## Live Anomaly Demonstration

Once the Kubernetes environment and MLSE application are running, controlled anomalies can be injected into the microservice application.

Run:

```powershell
python scripts/inject_random_anomalies.py --url http://127.0.0.1:8080
```

The injector communicates with the Online Boutique application and generates supported anomaly scenarios.

The live collector gathers the resulting telemetry, and the detection layers process the incoming information using their trained models.

## Pre-trained Models

MLSE uses pre-trained model artifacts for live inference.

| Layer | Model artifacts |
|---|---|
| Layer 1 | HGB, LSTM, LSTM scaler |
| Layer 2 | Random Forest, GraphSAGE, GraphSAGE scaler, feature manifest |
| Layer 3 | HGB session pipeline, TinyBERT model and tokenizer assets |

The model artifacts and their required inference configurations are included in the repository. Dataset files and model-training pipelines are not included.

## Datasets and Research Sources

The models were developed using datasets relevant to cloud infrastructure monitoring, microservice network behaviour, and application-level anomaly detection.

The project draws on the following research datasets:

- **RE2-OB:** Infrastructure and resource anomaly data.
- **RE2-OB:** Online Boutique microservice traces and service interaction data.
- **Self created based on patterns available in RE2-OB:** Application-level microservice fault and anomaly data.

The datasets are not bundled with this repository. Please refer to their original publications and dataset repositories for access, licensing, and usage conditions.

## Repository Scope

This repository focuses on the **deployed MLSE application and live inference workflow**.

It includes:

- Application and inference source code
- Pre-trained model artifacts
- Required inference configurations
- Live telemetry collection components
- Kubernetes network probe deployment utilities
- Anomaly injection utilities
- Dashboard and startup components

It does not include:

- Original training datasets
- Generated training datasets
- Dataset preprocessing and model-training pipelines
- Local runtime databases and diagnostic records
- Development-only experiment outputs

## Future Improvements

- Expanded anomaly coverage across additional microservice environments.
- Improved cross-layer anomaly correlation.
- Enhanced detection robustness under changing workloads.
- Additional monitoring and investigation capabilities.

## License

Add the project's chosen open-source license before publishing or distributing the repository.

---

**MLSE — Multi-Layered Cloud Anomaly Detection**

*Monitoring cloud behaviour. Detecting anomalies. Connecting insights across layers.*
