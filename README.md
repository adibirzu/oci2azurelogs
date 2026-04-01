# oci2azurelogs

[![License: UPL](https://img.shields.io/badge/license-UPL-green)](https://img.shields.io/badge/license-UPL-green)

Stream OCI logs (audit, VCN flow, Cloud Guard, custom) from OCI Streaming into Azure Event Hub and optionally forward to Microsoft Sentinel.

This is a personal project to demonstrate multicloud log integration capabilities, not an Oracle product.

## End-to-End Architecture

```
                          OCI                                            Azure
 ┌──────────────────────────────────────┐      ┌──────────────────────────────────────────────┐
 │                                      │      │                                              │
 │  OCI Services (Audit, VCN, CG, ...)  │      │                                              │
 │         │                            │      │                                              │
 │         ▼                            │      │                                              │
 │  Service Connector Hub               │      │                                              │
 │         │                            │      │                                              │
 │         ▼                            │      │                                              │
 │  OCI Streaming                       │      │  Azure Function (timer, polls every 1 min)   │
 │  (Kafka-compatible)  ───────────────────────▶  _enrich(): cloudProvider=OCI tag             │
 │                                      │      │         │                                    │
 │                                      │      │         ▼                                    │
 │                                      │      │  Azure Event Hub ─────────────┐              │
 │                                      │      │         │                     │              │
 │                                      │      │         ▼                     ▼              │
 │                                      │      │  Sentinel (optional)    Downstream systems   │
 │                                      │      │  OCILogs_CL table       (Splunk, Databricks) │
 │                                      │      │                                              │
 └──────────────────────────────────────┘      └──────────────────────────────────────────────┘
```

### Data Flow (Tested)

```
OCI VCN Flow Logs / Audit Logs / Cloud Guard Events
  → OCI Service Connector Hub
  → OCI Streaming (e.g., Logs2Splunk stream, eu-frankfurt-1)
  → Azure Function (Timer trigger, polls OCI Streaming REST API)
  → Enrichment: inject cloudProvider=OCI, flatten CloudEvents envelope
  → Azure Event Hub (oci2azure-logs/oci-inbound-logs, westeurope)
  → [Optional] Sentinel forwarding script → OCILogs_CL table
```

## Choosing Your Approach

| | CCF Connector (Sentinel Content Hub) | Azure Function (this repo) |
|-|--------------------------------------|----------------------------|
| **Best for** | Sentinel-only ingestion | Event Hub, Sentinel, or both |
| **Architecture** | Fully SaaS — no compute to manage | Azure Function + optional Sentinel script |
| **Table schema** | `OCI_LogsV2_CL` — 200+ typed columns, ASIM-aligned | `OCILogs_CL` — enriched JSON with `cloudProvider` tag |
| **Offset tracking** | Managed by Sentinel backend | In-memory (resets on cold start) |
| **Enrichment** | Fixed KQL transform (150+ field mappings) | Customizable `_enrich()` function |
| **Multi-stream** | Yes (v3.0.6+), group cursors (v3.0.9+) | Single stream per function instance |
| **Cost** | Included in Sentinel ingestion | Function App + Storage Account |
| **Maintenance** | Microsoft-managed | You maintain the code |
| **Status** | GA (v3.0.3+, Aug 2025) | Active, E2E tested |

### When to use the CCF Connector

- You only need OCI logs in **Microsoft Sentinel**
- You want a **zero-maintenance** managed solution
- You need **rich schema** with 200+ typed columns and ASIM field alignment

### When to use the Azure Function

- You need OCI logs in **Azure Event Hub** (for Splunk, Databricks, custom pipelines)
- You need **Event Hub + Sentinel** (function sends to Event Hub, then forward to Sentinel)
- You need **custom enrichment** logic (CEF mapping, field transforms, filtering)
- You need to send to **non-Sentinel targets** (Azure Monitor, custom APIs)

---

## CCF Connector (Recommended for Sentinel-Only)

The official **Oracle Cloud Infrastructure** solution in Microsoft Sentinel Content Hub uses the [Codeless Connector Framework (CCF)](https://learn.microsoft.com/en-us/azure/sentinel/create-codeless-connector).

```
OCI Streaming REST API
  → Sentinel CCF Poller (kind: "OCI", 1 QPS, 5-min window)
  → Data Collection Rule (KQL: 150+ field mappings)
  → OCI_LogsV2_CL table (200+ typed columns)
```

### Quick Setup

1. **OCI side**: Create Stream + Service Connector Hub routing logs to the stream
2. **Azure side**: Sentinel → Content Hub → search "Oracle Cloud Infrastructure" → Install
3. **Connect**: Data Connectors → "Oracle Cloud Infrastructure (via Codeless Connector Framework)" → provide OCI credentials

For details, see [docs/CCF_VS_FUNCTION.md](docs/CCF_VS_FUNCTION.md).

> **Note**: The older `OCI_logs_API_FunctionApp` connector in Content Hub is **deprecated** — use CCF or this project's Function instead.

---

## Azure Function Pipeline (Event Hub + Optional Sentinel)

### Repository Layout

```
├── function/OCIStreamingToAzure/
│   ├── oci_to_azure/__init__.py       # Core: OCI consumer + Event Hub/Sentinel senders + enrichment
│   ├── oci_to_azure/function.json     # Timer trigger binding
│   ├── requirements.txt               # azure-functions, azure-eventhub, oci, requests
│   ├── host.json                      # Function host config
│   └── .funcignore                    # Excluded from deployment
├── scripts/
│   ├── lib/common.sh                  # Shared helpers (logging, prompts, env management)
│   ├── setup_oci_to_azure.sh          # Interactive setup wizard → .env.local
│   ├── deploy_function.sh             # Package and deploy to Azure Functions
│   ├── test_oci_credentials.py        # Validate OCI API credentials
│   ├── e2e_test.py                    # Full pipeline E2E test (6 steps)
│   └── eventhub_to_sentinel.py        # [Optional] Forward Event Hub → Sentinel
├── deploy/
│   └── azuredeploy.json               # ARM template for one-click Azure deployment
├── docs/
│   └── CCF_VS_FUNCTION.md             # Detailed CCF vs Function comparison
├── .env.example                       # Configuration template
└── LICENSE.txt                        # UPL v1.0
```

### Prerequisites

| Tool | Version | Purpose |
|------|---------|---------|
| Azure CLI (`az`) | Latest | Azure resource provisioning |
| Python | 3.11+ | Azure Function runtime, scripts |
| OCI CLI (`oci`) | Latest | OCI credential validation |
| OCI Python SDK | >= 2.124.0 | Streaming consumer |
| `zip` | Any | Packaging the function |

**OCI requirements:**
- Streaming service with an active stream receiving logs via Service Connector Hub
- API signing key configured (`~/.oci/config` or environment variables)
- IAM policy: user must read streams in the source compartment

**Azure requirements:**
- Azure subscription with permission to create Function App + Storage + Event Hub
- For Sentinel forwarding: Log Analytics workspace ID and shared key
- Authenticated via `az login`

### Quick Start

#### Step 1: Configure

```bash
git clone <this-repo>
cd oci2azurelogs
cp .env.example .env.local
# Edit .env.local with your values, or use the interactive wizard:
bash scripts/setup_oci_to_azure.sh
```

#### Step 2: Validate OCI credentials

```bash
python scripts/test_oci_credentials.py
```

#### Step 3: Run E2E test

```bash
python scripts/e2e_test.py
```

Expected output:
```
  PASS  env              — Environment variables validated
  PASS  oci_creds        — OCI API credentials accepted
  PASS  oci_read         — Messages read from OCI Stream
  PASS  enrich           — cloudProvider=OCI tag injected
  PASS  eh_send          — Records sent to Azure Event Hub
  PASS  eh_readback      — Records verified on Event Hub
```

#### Step 4: Deploy the Azure Function

```bash
bash scripts/deploy_function.sh
```

#### Step 5: Monitor

```bash
az functionapp log tail --name <your-function-app> --resource-group <your-rg>
```

#### Step 6 (Optional): Forward Event Hub logs to Sentinel

Once logs are flowing to Event Hub, you can optionally forward them to Microsoft Sentinel. See the [Sentinel Forwarding](#sentinel-forwarding-optional) section below.

---

### Sentinel Forwarding (Optional)

After OCI logs land in Azure Event Hub, you can forward them to Microsoft Sentinel's Log Analytics workspace. This creates a `OCILogs_CL` custom log table that you can query with KQL and use in Sentinel analytics rules.

#### Prerequisites

1. A **Log Analytics workspace** linked to Sentinel
2. The workspace **ID** and **primary/secondary shared key**:
   - Azure Portal → Log Analytics workspace → Agents → Log Analytics agent instructions
   - Or via CLI:
     ```bash
     # Get workspace ID
     az monitor log-analytics workspace show \
       --resource-group <rg> --workspace-name <name> \
       --query customerId -o tsv

     # Get shared key
     az monitor log-analytics workspace get-shared-keys \
       --resource-group <rg> --workspace-name <name> \
       --query primarySharedKey -o tsv
     ```

3. Add to `.env.local`:
   ```bash
   AZURE_LOG_ANALYTICS_WORKSPACE_ID='<workspace-id>'
   AZURE_LOG_ANALYTICS_SHARED_KEY='<primary-key>'
   AZURE_LOG_TYPE='OCILogs'    # Table will appear as OCILogs_CL
   ```

#### Option A: Automated Script

The `eventhub_to_sentinel.py` script consumes events from Event Hub and pushes them to Sentinel via the [Log Analytics Data Collector API](https://learn.microsoft.com/en-us/azure/azure-monitor/logs/data-collector-api).

```bash
# One-shot: drain all current Event Hub events to Sentinel
python scripts/eventhub_to_sentinel.py

# Continuous: keep forwarding as events arrive (Ctrl+C to stop)
python scripts/eventhub_to_sentinel.py --continuous

# Dry-run: preview events without sending to Sentinel
python scripts/eventhub_to_sentinel.py --dry-run

# Override the custom log table name
python scripts/eventhub_to_sentinel.py --log-type OCIFlowLogs

# Adjust batch size and drain timeout
python scripts/eventhub_to_sentinel.py --batch-size 100 --timeout 60
```

#### Option B: Manual (az CLI + curl)

For a quick manual test without the script:

```bash
# 1. Read one event from Event Hub using the Azure SDK
python3 -c "
from azure.eventhub import EventHubConsumerClient
import json, os

consumer = EventHubConsumerClient.from_connection_string(
    conn_str=os.environ['AZURE_EVENTHUB_CONNECTION_STRING'],
    consumer_group='\$Default',
    eventhub_name=os.environ['AZURE_EVENTHUB_NAME'],
)

received = []
def on_event(ctx, event):
    if event:
        received.append(event.body_as_str())
        ctx.update_checkpoint(event)

import threading
t = threading.Thread(target=lambda: consumer.receive(
    on_event=on_event, starting_position='-1', max_wait_time=5), daemon=True)
t.start(); t.join(timeout=15); consumer.close()

print(f'Received {len(received)} events')
with open('/tmp/oci_events.json', 'w') as f:
    records = [json.loads(r) for r in received]
    json.dump(records, f, indent=2)
print('Saved to /tmp/oci_events.json')
"

# 2. Send to Sentinel using curl + HMAC-SHA256 signing
WORKSPACE_ID="<your-workspace-id>"
SHARED_KEY="<your-shared-key>"
LOG_TYPE="OCILogs"
BODY=$(cat /tmp/oci_events.json)
CONTENT_LENGTH=${#BODY}
RFC1123_DATE=$(date -u '+%a, %d %b %Y %H:%M:%S GMT')
STRING_TO_SIGN="POST\n${CONTENT_LENGTH}\napplication/json\nx-ms-date:${RFC1123_DATE}\n/api/logs"
SIGNATURE=$(printf '%s' "$STRING_TO_SIGN" | \
  openssl dgst -sha256 -hmac "$(echo "$SHARED_KEY" | base64 -d)" -binary | \
  base64)

curl -s -X POST \
  "https://${WORKSPACE_ID}.ods.opinsights.azure.com/api/logs?api-version=2016-04-01" \
  -H "Content-Type: application/json" \
  -H "Authorization: SharedKey ${WORKSPACE_ID}:${SIGNATURE}" \
  -H "Log-Type: ${LOG_TYPE}" \
  -H "x-ms-date: ${RFC1123_DATE}" \
  -H "time-generated-field: time" \
  -d "$BODY" \
  -w "\nHTTP Status: %{http_code}\n"

# Expected: HTTP Status: 200
# Data appears in Sentinel under OCILogs_CL within ~5-10 minutes
```

#### Option C: Built-in Function Target Mode

Alternatively, set `TARGET_MODE=both` in `.env.local` to have the Azure Function send directly to both Event Hub and Sentinel simultaneously (no separate script needed):

```bash
TARGET_MODE='both'
AZURE_EVENTHUB_CONNECTION_STRING='...'
AZURE_EVENTHUB_NAME='oci-inbound-logs'
AZURE_LOG_ANALYTICS_WORKSPACE_ID='...'
AZURE_LOG_ANALYTICS_SHARED_KEY='...'
AZURE_LOG_TYPE='OCILogs'
```

#### Querying OCI Logs in Sentinel

Once data is ingested, query it in Log Analytics:

```kql
// All OCI logs from the last 24 hours
OCILogs_CL
| where TimeGenerated > ago(24h)
| where cloudProvider_s == "OCI"

// VCN Flow Logs: top talkers by bytes
OCILogs_CL
| where type_s == "com.oraclecloud.vcn.flowlogs.DataEvent"
| extend srcIP = tostring(data_sourceAddress_s),
         dstIP = tostring(data_destinationAddress_s),
         bytesOut = toint(data_bytesOut_d)
| summarize TotalBytes=sum(bytesOut) by srcIP, dstIP
| top 20 by TotalBytes

// Audit events: failed operations
OCILogs_CL
| where type_s contains "audit"
| where data_response_status_d >= 400
| project TimeGenerated, data_eventName_s, data_identity_principalName_s,
          data_response_status_d, data_request_path_s
```

---

### Polling Strategy

The function uses a **timer trigger** (default: every minute). Messages are consumed via OCI's cursor-based API:

- **First run**: `TRIM_HORIZON` cursor (read from earliest available)
- **Subsequent runs**: `AFTER_OFFSET` cursor (resume from last processed offset)
- **Offset persistence**: In-memory between warm invocations; resets on cold start

### Enrichment

Each OCI log record (CloudEvents format) is enriched with `"cloudProvider": "OCI"`. The `_enrich()` function in `__init__.py` is customizable for:
- Mapping OCI fields to CEF for Sentinel analytics rules
- Adding custom tags per log type
- Filtering or transforming specific event types

### One-Click Azure Deployment

Use the ARM template `deploy/azuredeploy.json` for portal-based deployment:

1. Package: `cd function/OCIStreamingToAzure && zip -r ../../oci2azurelogs-function.zip .`
2. Upload the zip to a publicly accessible location (or use a SAS URL)
3. Azure Portal → Custom Deployment → Load template → fill parameters

### Environment Variables

| Variable | Required | Description |
|----------|----------|-------------|
| `OCI_STREAM_OCID` | Yes | OCI Stream OCID |
| `OCI_MESSAGE_ENDPOINT` | Yes | OCI Streaming message endpoint |
| `OCI_USER_OCID` | Yes | OCI User OCID (API signing) |
| `OCI_KEY_CONTENT` | Yes | Private key PEM content |
| `OCI_FINGERPRINT` | Yes | API key fingerprint |
| `OCI_TENANCY_OCID` | Yes | OCI Tenancy OCID |
| `OCI_REGION` | Yes | OCI region (e.g., `eu-frankfurt-1`) |
| `TARGET_MODE` | No | `eventhub`, `sentinel`, or `both` (default: `eventhub`) |
| `AZURE_EVENTHUB_CONNECTION_STRING` | If Event Hub | Event Hub connection string (Send+Listen) |
| `AZURE_EVENTHUB_NAME` | If Event Hub | Event Hub name |
| `AZURE_LOG_ANALYTICS_WORKSPACE_ID` | If Sentinel | Log Analytics workspace ID |
| `AZURE_LOG_ANALYTICS_SHARED_KEY` | If Sentinel | Log Analytics shared key |
| `AZURE_LOG_TYPE` | No | Custom log type (default: `OCILogs`, appears as `OCILogs_CL`) |
| `TIMER_SCHEDULE` | No | NCRONTAB schedule (default: `0 */1 * * * *`) |
| `MAX_MESSAGES_PER_POLL` | No | Max messages per poll (default: 100) |

## Related Projects

- [azurelogs2oci](../azurelogs2oci) — The reverse direction: Azure Event Hub → OCI Streaming → OCI Log Analytics
- [Azure-Sentinel OCI Solution](https://github.com/Azure/Azure-Sentinel/tree/master/Solutions/Oracle%20Cloud%20Infrastructure) — Official Microsoft Sentinel OCI connector (CCF + deprecated Function)
- [Azure-Sentinel OCI CCP Connector](https://github.com/Azure/Azure-Sentinel/tree/master/Solutions/Oracle%20Cloud%20Infrastructure/Data%20Connectors/Oracle_Cloud_Infrastructure_CCP) — CCF connector source (ARM template, DCR, table schema)

## License

[UPL v1.0](LICENSE.txt)
