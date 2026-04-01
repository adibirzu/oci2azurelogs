# CCF Connector vs Azure Function: Decision Guide

## Overview

There are two ways to get OCI logs into Azure:

1. **Codeless Connector Framework (CCF)** — a fully managed Sentinel-native connector
2. **Azure Function** — a self-managed timer-triggered function (this project)

This document helps you decide which approach fits your use case.

## Architecture Comparison

### CCF Connector (Sentinel Content Hub)

```
OCI Streaming REST API
  │
  ▼
Sentinel CCF Poller (kind: "OCI")         ← Microsoft-managed SaaS
  │  • Native OCI API signing
  │  • 1 QPS rate limit, 5-min query window
  │  • Managed cursor / offset tracking
  │  • Multi-stream, multi-partition (v3.0.6+)
  │  • Group cursors (v3.0.9+)
  │
  ▼
Data Collection Rule (DCR)
  │  • KQL transform with 150+ field mappings
  │  • Flattens nested OCI JSON into typed columns
  │  • ASIM-aligned fields (SrcIpAddr, DstIpAddr, etc.)
  │
  ▼
OCI_LogsV2_CL table (200+ columns)       ← Log Analytics / Sentinel
```

### Azure Function (This Project)

```
OCI Streaming REST API
  │
  ▼
Azure Function (Timer trigger)            ← You manage compute + code
  │  • OCI Python SDK consumer
  │  • TRIM_HORIZON / AFTER_OFFSET cursors
  │  • In-memory offset (resets on cold start)
  │
  ▼
_enrich() function                        ← Fully customizable
  │  • cloudProvider: OCI tag
  │  • Custom field mapping, filtering, CEF
  │
  ├──▶ Azure Event Hub                   ← TARGET_MODE=eventhub
  │      │
  │      ├──▶ [Optional] eventhub_to_sentinel.py ──▶ Sentinel (OCILogs_CL)
  │      │    (one-shot drain or continuous consumer)
  │      │
  │      └──▶ Downstream: Splunk, Databricks, ADLS, custom consumers
  │
  ├──▶ Sentinel Data Collector API        ← TARGET_MODE=sentinel
  │      └── OCILogs_CL (enriched JSON)
  │
  └──▶ Both Event Hub + Sentinel          ← TARGET_MODE=both
```

### Event Hub → Sentinel Forwarding (Optional Step)

When using `TARGET_MODE=eventhub`, you can add Sentinel as a second hop:

```
OCI Stream ──▶ Azure Function ──▶ Event Hub ──┬──▶ eventhub_to_sentinel.py ──▶ Sentinel
                                              │
                                              └──▶ Splunk / Databricks / ADLS
```

This decouples OCI ingestion from Sentinel delivery — Event Hub acts as a durable
buffer, and the Sentinel forwarding script can run independently (one-shot or continuous).

Three options for the Sentinel step:
- **Script**: `python scripts/eventhub_to_sentinel.py` (automated, supports drain/continuous)
- **Manual**: `curl` with HMAC-SHA256 signing (see README for full command)
- **Built-in**: Set `TARGET_MODE=both` to skip Event Hub forwarding entirely

## Decision Matrix

| Requirement | Use CCF | Use Function |
|-------------|---------|-------------|
| Sentinel-only ingestion | Yes | |
| Event Hub target | | Yes |
| Both Sentinel + Event Hub | | Yes |
| Zero maintenance | Yes | |
| Custom enrichment / filtering | | Yes |
| Rich typed schema (200+ columns) | Yes | |
| Multi-stream support | Yes (native) | Manual (deploy N instances) |
| Offset persistence across restarts | Yes (managed) | No (in-memory) |
| Cost-sensitive (no extra compute) | Yes | |
| Non-Sentinel targets (custom APIs) | | Yes |
| Need to transform before ingestion | | Yes |
| CloudGuard events (non-audit) | | Yes (CCF covers audit + VCN flow) |

## When to Combine Both

You can run **both** approaches simultaneously from the same OCI Stream (OCI Streaming supports multiple consumers). Common patterns:

### Pattern 1: CCF for Sentinel + Function for Event Hub
```
OCI Stream ──┬──▶ CCF Connector  ──▶ Sentinel (OCI_LogsV2_CL, 200+ typed columns)
             │
             └──▶ Azure Function ──▶ Event Hub ──▶ Splunk / Databricks / ADLS
```

### Pattern 2: Function → Event Hub → fan-out to Sentinel + downstream
```
OCI Stream ──▶ Azure Function ──▶ Event Hub ──┬──▶ eventhub_to_sentinel.py ──▶ Sentinel
                                              │                                (OCILogs_CL)
                                              ├──▶ Splunk HEC
                                              └──▶ ADLS / Databricks
```

### Pattern 3: Function directly to both (simplest)
```
OCI Stream ──▶ Azure Function (TARGET_MODE=both) ──┬──▶ Event Hub
                                                    └──▶ Sentinel (OCILogs_CL)
```

Pattern 1 gives Sentinel the richest schema (ASIM-aligned). Pattern 2 uses Event Hub as a durable buffer with independent consumers. Pattern 3 is the simplest but couples both targets.

## CCF Setup (Quick Reference)

### OCI Side

1. **Create Stream Pool + Stream** in OCI Console → Streaming
2. **Create Service Connector Hub** rule: Log Group → Stream
3. **Generate API Signing Key**: User Settings → API Keys → Add

### Azure Side

1. **Install Solution**: Sentinel → Content Hub → search "Oracle Cloud Infrastructure" → Install
2. **Open Connector**: Data Connectors → "Oracle Cloud Infrastructure (via Codeless Connector Framework)"
3. **Add Connection**: Provide Stream OCID, endpoint, PEM key, fingerprint, tenant/user OCIDs, partition, cursor type

### CCF Configuration Parameters

| Parameter | Description | Example |
|-----------|-------------|---------|
| Stream OCID | OCI Stream identifier | `ocid1.stream.oc1.iad.aaaa...` |
| Service Endpoint | Streaming message endpoint | `https://cell-1.streaming.us-ashburn-1.oci.oraclecloud.com` |
| Cursor Type | `TRIM_HORIZON` or `LATEST` | `TRIM_HORIZON` |
| Partition / Group Name | Stream partition or consumer group | `0` or group name |
| Tenant ID | OCI Tenancy OCID | `ocid1.tenancy.oc1..aaaa...` |
| User ID | OCI User OCID | `ocid1.user.oc1..aaaa...` |
| PEM File | Private key content | `-----BEGIN PRIVATE KEY-----...` |
| Public Fingerprint | API key fingerprint | `ab:cd:ef:12:34:...` |
| Passphrase | Key passphrase (if encrypted) | (optional) |

## Known Issues and Limitations

### CCF Connector

- **Rate limit**: 1 QPS — may lag behind high-volume streams
- **Query window**: 5-minute polling intervals (not real-time)
- **Fixed schema**: Cannot customize the KQL transform or table structure
- **OCI log types**: Primarily audit logs and VCN flow logs; other log types may need the Function approach

### Azure Function

- **Cold start offset loss**: Offset is in-memory; cold starts re-read from TRIM_HORIZON
- **Single partition**: One function instance per stream partition
- **Duplicate risk**: Without durable offset tracking, duplicates are possible after restarts
- **Maintenance burden**: You manage code updates, dependency patches, and scaling

### Deprecated Function Connector

The **old** `OCI_logs_API_FunctionApp` connector in Sentinel Content Hub is **deprecated** as of v3.0.2 (July 2025). It had:
- [Duplicate log ingestion bugs](https://github.com/Azure/Azure-Sentinel/issues/10863) (same event ingested 2-30x)
- 500 column limit issues causing dropped logs
- Higher operational cost vs CCF

Do not use the deprecated connector. Use CCF for Sentinel, or this project's Function for Event Hub targets.

## References

- [Create a codeless connector for Microsoft Sentinel](https://learn.microsoft.com/en-us/azure/sentinel/create-codeless-connector)
- [Azure Marketplace: Oracle Cloud Infrastructure Solution](https://azuremarketplace.microsoft.com/en-us/marketplace/apps/azuresentinel.azure-sentinel-solution-ocilogs)
- [Azure-Sentinel OCI Solution Source](https://github.com/Azure/Azure-Sentinel/tree/master/Solutions/Oracle%20Cloud%20Infrastructure)
- [Oracle A-Team: Integrate OCI Streaming with Sentinel](https://www.ateam-oracle.com/integrate-oci-streaming-with-microsoft-sentinel-new-preview-module)
- [dbi-services: Sending OCI logs to Sentinel](https://www.dbi-services.com/blog/sending-oci-logs-to-microsoft-azure-sentinel-with-oci-streams/)
