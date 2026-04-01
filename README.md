# oci2azurelogs

[![License: UPL](https://img.shields.io/badge/license-UPL-green)](https://img.shields.io/badge/license-UPL-green)

Stream OCI logs from OCI Streaming into Azure Sentinel or Azure Event Hub — using a timer-triggered Azure Function that polls OCI Streaming and forwards enriched records to Azure.

This is a personal project to demonstrate multicloud log integration capabilities, not an Oracle product.

## Overview

This project implements a log-shipping pipeline that consumes telemetry from **OCI Streaming** (Kafka-compatible) and ingests it into **Azure Sentinel** (via Log Analytics Data Collector API) and/or **Azure Event Hub** for downstream processing.

```
OCI Streaming (Kafka-compatible)
  → Azure Function (Timer trigger + poll OCI Stream)
  → Enrichment (cloudProvider: OCI tag injection)
  → Azure Event Hub (for downstream pipelines)
  → Azure Sentinel / Log Analytics (for SIEM correlation)
```

### Target Modes

| Mode | Description |
|------|-------------|
| `eventhub` | Forward logs to Azure Event Hub only |
| `sentinel` | Forward logs to Azure Sentinel (Log Analytics Data Collector API) |
| `both` | Forward to both Event Hub and Sentinel simultaneously |

## Repository Layout

```
├── function/OCIStreamingToAzure/
│   ├── oci_to_azure/__init__.py    # Function logic (OCI consumer + Azure senders + enrichment)
│   ├── oci_to_azure/function.json  # Timer trigger binding
│   ├── requirements.txt            # azure-functions, azure-eventhub, oci, requests
│   ├── host.json                   # Function host configuration
│   └── .funcignore                 # Files excluded from deployment
├── scripts/
│   ├── lib/common.sh               # Shared helpers (logging, prompts, env management)
│   ├── setup_oci_to_azure.sh       # Interactive setup wizard
│   ├── deploy_function.sh          # Package and deploy to Azure Functions
│   └── test_oci_credentials.py     # Validate OCI API credentials
├── deploy/
│   └── azuredeploy.json            # Azure portal ARM template (one-click deployment)
├── .env.example                    # Configuration template (copy to .env.local)
└── LICENSE.txt                     # UPL v1.0
```

## Prerequisites

| Tool | Version | Purpose |
|------|---------|---------|
| Azure CLI (`az`) | Latest | Azure resource provisioning |
| Python | 3.11+ | Azure Function runtime |
| OCI CLI (`oci`) | Latest | OCI credential validation |
| OCI Python SDK | >= 2.124.0 | Streaming consumer |
| `zip` | Any | Packaging the function |

**OCI requirements:**
- Streaming service with an active stream containing log data
- API signing key configured (`~/.oci/config` or environment variables)
- IAM policy: user must read streams in the source compartment

**Azure requirements:**
- Azure subscription with permission to create Function App + Storage
- For Event Hub target: Event Hub namespace with Send permission
- For Sentinel target: Log Analytics workspace ID and shared key
- Authenticated via `az login`

## Quick Start

### 1. Clone and configure

```bash
git clone <this-repo>
cd oci2azurelogs
cp .env.example .env.local
# Edit .env.local with your values, or use the interactive wizard:
bash scripts/setup_oci_to_azure.sh
```

### 2. Validate OCI credentials

```bash
python scripts/test_oci_credentials.py
```

### 3. Deploy the Azure Function

```bash
bash scripts/deploy_function.sh
```

### 4. Monitor

```bash
az functionapp log tail --name <your-function-app> --resource-group <your-rg>
```

## One-Click Azure Deployment

Use the ARM template in `deploy/azuredeploy.json` for portal-based deployment:

1. Upload `oci2azurelogs-function.zip` to a publicly accessible location (or use a SAS URL)
2. Deploy via Azure Portal → Custom Deployment → Load template
3. Fill in the OCI Streaming and Azure target parameters

## Architecture

### Polling Strategy

The function uses a **timer trigger** (default: every minute) because OCI Streaming has no native Azure Function binding. Messages are consumed using OCI's cursor-based API:

- **First run**: `TRIM_HORIZON` cursor (read from earliest available message)
- **Subsequent runs**: `AFTER_OFFSET` cursor (resume from last processed offset)
- **Offset persistence**: In-memory between warm invocations; resets on cold start (bounded by OCI stream retention period)

### Sentinel Integration

The Sentinel target uses the [Log Analytics Data Collector API](https://learn.microsoft.com/en-us/azure/azure-monitor/logs/data-collector-api) with HMAC-SHA256 signed requests. Records appear in the custom log table `OCILogs_CL` (or your configured `AZURE_LOG_TYPE` + `_CL` suffix).

### Enrichment

Each OCI log record is enriched with `"cloudProvider": "OCI"` to enable cross-cloud correlation in Sentinel analytics rules. The `_enrich()` function in `__init__.py` can be customized for additional field mapping.

## Environment Variables

| Variable | Required | Description |
|----------|----------|-------------|
| `OCI_STREAM_OCID` | Yes | OCI Stream OCID |
| `OCI_MESSAGE_ENDPOINT` | Yes | OCI Streaming message endpoint |
| `OCI_USER_OCID` | Yes | OCI User OCID (API signing) |
| `OCI_KEY_CONTENT` | Yes | Private key PEM content |
| `OCI_FINGERPRINT` | Yes | API key fingerprint |
| `OCI_TENANCY_OCID` | Yes | OCI Tenancy OCID |
| `OCI_REGION` | Yes | OCI region (e.g., `us-ashburn-1`) |
| `TARGET_MODE` | No | `eventhub`, `sentinel`, or `both` (default: `eventhub`) |
| `AZURE_EVENTHUB_CONNECTION_STRING` | If Event Hub | Event Hub connection string |
| `AZURE_EVENTHUB_NAME` | If Event Hub | Event Hub name |
| `AZURE_LOG_ANALYTICS_WORKSPACE_ID` | If Sentinel | Log Analytics workspace ID |
| `AZURE_LOG_ANALYTICS_SHARED_KEY` | If Sentinel | Log Analytics shared key |
| `AZURE_LOG_TYPE` | No | Custom log type (default: `OCILogs`) |
| `TIMER_SCHEDULE` | No | NCRONTAB schedule (default: `0 */1 * * * *`) |
| `MAX_MESSAGES_PER_POLL` | No | Max messages per poll (default: 100) |

## Related Projects

- [azurelogs2oci](https://github.com/example/azurelogs2oci) — The reverse direction: Azure Event Hub → OCI Streaming → OCI Log Analytics

## License

[UPL v1.0](LICENSE.txt)
