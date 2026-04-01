# oci2azurelogs

[![License: UPL](https://img.shields.io/badge/license-UPL-green)](https://img.shields.io/badge/license-UPL-green)

Stream OCI logs from OCI Streaming into Azure Sentinel or Azure Event Hub — two approaches depending on your use case.

This is a personal project to demonstrate multicloud log integration capabilities, not an Oracle product.

## Choosing Your Approach

This project provides **two ingestion paths**. Pick the one that fits your use case:

| | CCF Connector (Sentinel Content Hub) | Azure Function (this repo) |
|-|--------------------------------------|----------------------------|
| **Best for** | Sentinel-only ingestion | Event Hub, Sentinel, or both |
| **Architecture** | Fully SaaS — no compute to manage | Azure Function App (timer-triggered) |
| **Table schema** | `OCI_LogsV2_CL` — 200+ typed columns, ASIM-aligned | `OCILogs_CL` — raw JSON with `cloudProvider` tag |
| **Offset tracking** | Managed by Sentinel backend | In-memory (resets on cold start) |
| **Enrichment** | Fixed KQL transform (150+ field mappings) | Customizable `_enrich()` function |
| **Multi-stream** | Yes (v3.0.6+), group cursors (v3.0.9+) | Single stream per function instance |
| **Cost** | Included in Sentinel ingestion | Function App + Storage Account |
| **Maintenance** | Microsoft-managed | You maintain the code |
| **Deployment** | One-click Content Hub install | ARM template or script deploy |
| **Status** | GA (v3.0.3+, Aug 2025) | Active |

### When to use the CCF Connector

- You only need OCI logs in **Microsoft Sentinel**
- You want a **zero-maintenance** managed solution
- You need **rich schema** with 200+ typed columns and ASIM field alignment
- You need **multi-stream / multi-partition** support with managed cursors

### When to use the Azure Function

- You need OCI logs in **Azure Event Hub** (for Splunk, Databricks, custom pipelines)
- You need **both** Event Hub and Sentinel simultaneously
- You need **custom enrichment** logic (CEF mapping, field transforms, filtering)
- You need to send to **non-Sentinel targets** (Azure Monitor, custom APIs)
- You're ingesting from a source that the CCF connector doesn't cover

## CCF Connector (Recommended for Sentinel)

The official **Oracle Cloud Infrastructure** solution in Microsoft Sentinel Content Hub uses the [Codeless Connector Framework (CCF)](https://learn.microsoft.com/en-us/azure/sentinel/create-codeless-connector) — a fully SaaS poller built into the Sentinel platform with native OCI API signing support.

### Architecture

```
OCI Streaming REST API
  → Sentinel CCF Poller (kind: "OCI", 1 QPS, 5-min query window)
  → Data Collection Rule (KQL transform: 150+ field mappings)
  → OCI_LogsV2_CL table (200+ typed columns)
```

### Quick Setup

1. **OCI side**: Create a Stream/Stream Pool + Service Connector Hub routing logs to the stream
2. **Azure side**: Sentinel → Content Hub → search "Oracle Cloud Infrastructure" → Install
3. **Connect**: Sentinel → Data Connectors → "Oracle Cloud Infrastructure (via Codeless Connector Framework)" → Open Connector Page → provide OCI credentials (Stream OCID, endpoint, PEM key, fingerprint, tenant/user OCIDs)

For detailed steps, see:
- [Oracle A-Team blog: Integrate OCI Streaming with Microsoft Sentinel](https://www.ateam-oracle.com/integrate-oci-streaming-with-microsoft-sentinel-new-preview-module)
- [dbi-services walkthrough](https://www.dbi-services.com/blog/sending-oci-logs-to-microsoft-azure-sentinel-with-oci-streams/)

### CCF Connector Source

The connector definition, DCR, table schema, and ARM template are maintained in the Azure-Sentinel repo:
- [`Solutions/Oracle Cloud Infrastructure/Data Connectors/Oracle_Cloud_Infrastructure_CCP/`](https://github.com/Azure/Azure-Sentinel/tree/master/Solutions/Oracle%20Cloud%20Infrastructure/Data%20Connectors/Oracle_Cloud_Infrastructure_CCP)

| File | Purpose |
|------|---------|
| `OCI_DataConnector_DataConnectorDefinition.json` | Connector UI definition |
| `OCI_DataConnector_PollingConfig.json` | OCI Streaming polling rules |
| `OCI_DataConnector_Table.json` | `OCI_LogsV2_CL` schema (200+ columns) |
| `OCI_DataConnector_DCR.json` | Data Collection Rule with KQL transforms |
| `azuredeploy_OCI_DataConnector_poller_connector.json` | Full ARM deployment template |

### Version History

| Version | Date | Change |
|---------|------|--------|
| 3.0.9 | Feb 2026 | Added group cursor capability |
| 3.0.6 | Dec 2025 | Multiple streams and partitions |
| 3.0.3 | Aug 2025 | CCF connector GA |
| 3.0.2 | Jul 2025 | CCF connector introduced (preview) |

> **Note**: The older `OCI_logs_API_FunctionApp` connector in Content Hub is **deprecated**. It used an Azure Function similar to this project's approach and had [known duplicate ingestion issues](https://github.com/Azure/Azure-Sentinel/issues/10863). Use the CCF connector instead.

---

## Azure Function (Event Hub + Custom Targets)

The Azure Function approach is for scenarios where CCF doesn't fit — primarily **Event Hub** targets and **custom enrichment**.

### Architecture

```
OCI Streaming (Kafka-compatible)
  → Azure Function (Timer trigger, polls every minute)
  → Enrichment (cloudProvider: OCI tag injection, customizable)
  → Azure Event Hub (for downstream pipelines)    ← TARGET_MODE=eventhub
  → Azure Sentinel / Log Analytics Data Collector  ← TARGET_MODE=sentinel
  → Both simultaneously                           ← TARGET_MODE=both
```

### Repository Layout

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
├── docs/
│   └── CCF_VS_FUNCTION.md          # Detailed comparison guide
├── .env.example                    # Configuration template (copy to .env.local)
└── LICENSE.txt                     # UPL v1.0
```

### Prerequisites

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

### Quick Start

#### 1. Clone and configure

```bash
git clone <this-repo>
cd oci2azurelogs
cp .env.example .env.local
# Edit .env.local with your values, or use the interactive wizard:
bash scripts/setup_oci_to_azure.sh
```

#### 2. Validate OCI credentials

```bash
python scripts/test_oci_credentials.py
```

#### 3. Deploy the Azure Function

```bash
bash scripts/deploy_function.sh
```

#### 4. Monitor

```bash
az functionapp log tail --name <your-function-app> --resource-group <your-rg>
```

### One-Click Azure Deployment

Use the ARM template in `deploy/azuredeploy.json` for portal-based deployment:

1. Upload `oci2azurelogs-function.zip` to a publicly accessible location (or use a SAS URL)
2. Deploy via Azure Portal → Custom Deployment → Load template
3. Fill in the OCI Streaming and Azure target parameters

### Polling Strategy

The function uses a **timer trigger** (default: every minute) because OCI Streaming has no native Azure Function binding. Messages are consumed using OCI's cursor-based API:

- **First run**: `TRIM_HORIZON` cursor (read from earliest available message)
- **Subsequent runs**: `AFTER_OFFSET` cursor (resume from last processed offset)
- **Offset persistence**: In-memory between warm invocations; resets on cold start (bounded by OCI stream retention period)

### Enrichment

Each OCI log record is enriched with `"cloudProvider": "OCI"` to enable cross-cloud correlation. The `_enrich()` function in `__init__.py` can be customized for:
- Mapping OCI fields to Azure Common Event Format (CEF)
- Adding custom tags for Sentinel analytics rules
- Filtering or transforming specific log types

### Environment Variables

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
- [Azure-Sentinel OCI Solution](https://github.com/Azure/Azure-Sentinel/tree/master/Solutions/Oracle%20Cloud%20Infrastructure) — Official Microsoft Sentinel OCI connector (CCF + deprecated Function)

## License

[UPL v1.0](LICENSE.txt)
