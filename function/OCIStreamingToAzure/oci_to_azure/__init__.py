import datetime
import hashlib
import hmac
import json
import logging
import os
import re
import textwrap
from base64 import b64decode, b64encode
from typing import Dict, List, Optional, Tuple

try:
    import azure.functions as func
except ImportError:
    func = None  # Allow importing module outside Azure Functions runtime

# OCI SDK
try:
    import oci
    OCI_SDK_OK = True
except Exception:
    OCI_SDK_OK = False
    logging.error("OCI SDK missing. Add 'oci' to requirements.txt")

# Azure Event Hubs SDK
try:
    from azure.eventhub import EventHubProducerClient, EventData
    EVENTHUB_SDK_OK = True
except Exception:
    EVENTHUB_SDK_OK = False
    logging.warning("Azure Event Hubs SDK not available — Event Hub target disabled")

# Sentinel / Log Analytics Data Collector API
try:
    import requests
    REQUESTS_OK = True
except Exception:
    REQUESTS_OK = False
    logging.warning("requests library not available — Sentinel target disabled")


# ── Globals / defaults ───────────────────────────────────────
DEFAULT_MAX_MESSAGES = int(os.getenv("MAX_MESSAGES_PER_POLL", 100))
DEFAULT_MAX_BATCH_BYTES = int(os.getenv("MAX_BATCH_BYTES", 1024 * 1024))
DEFAULT_TIMER_SCHEDULE = "0 */1 * * * *"

# In-memory cursor offset (persists across invocations within the same host)
_last_offset: Optional[str] = None

logging.getLogger("azure.core.pipeline.policies.http_logging_policy").setLevel(
    logging.ERROR
)


# ── OCI helpers ──────────────────────────────────────────────

def parse_key(key_input: str) -> str:
    """Parse OCI private key from single-line format into PEM."""
    try:
        normalized = (key_input or "").replace("\\n", "\n").strip()
        begin_match = re.search(r"-----BEGIN [A-Z ]+-----", normalized)
        end_match = re.search(r"-----END [A-Z ]+-----", normalized)
        if not begin_match or not end_match:
            raise ValueError("BEGIN/END markers not found")

        begin_line = begin_match.group()
        end_line = end_match.group()
        key_block = normalized[begin_match.end():end_match.start()]

        encr_lines = ""
        proc_type = re.search(r"Proc-Type: [^\n]+", key_block)
        dec_info = re.search(r"DEK-Info: [^\n]+", key_block)
        if proc_type:
            encr_lines += proc_type.group().strip() + "\n"
            key_block = key_block.replace(proc_type.group(), "")
        if dec_info:
            encr_lines += dec_info.group().strip() + "\n"
            key_block = key_block.replace(dec_info.group(), "")

        body_compact = re.sub(r"\s+", "", key_block)
        wrapped_body = "\n".join(textwrap.wrap(body_compact, 64))

        parts = [begin_line]
        if encr_lines:
            parts.append(encr_lines.rstrip("\n"))
        parts.append(wrapped_body)
        parts.append(end_line)
        return "\n".join(parts)
    except Exception:
        raise Exception("Error while reading OCI private key.")


def get_oci_config_from_env() -> dict:
    """Build OCI config dict from environment variables."""
    return {
        "user": os.environ["OCI_USER_OCID"],
        "key_content": parse_key(os.environ["OCI_KEY_CONTENT"]),
        "pass_phrase": os.environ.get("OCI_PASS_PHRASE", ""),
        "fingerprint": os.environ["OCI_FINGERPRINT"],
        "tenancy": os.environ["OCI_TENANCY_OCID"],
        "region": os.environ["OCI_REGION"],
    }


def mask(value: str, keep: int = 6) -> str:
    """Mask secrets for safe logging."""
    if not value:
        return ""
    return f"{value[:keep]}...***" if len(value) > keep else "***"


# ── OCI Stream Consumer ─────────────────────────────────────

class OciStreamConsumer:
    """Consume messages from an OCI Stream using cursor-based polling."""

    def __init__(self, config: dict, message_endpoint: str, stream_ocid: str):
        oci.config.validate_config(config)
        self.client = oci.streaming.StreamClient(
            config, service_endpoint=message_endpoint
        )
        self.stream_ocid = stream_ocid

    def create_cursor(
        self, partition: str = "0", offset: Optional[str] = None
    ) -> str:
        """Create a cursor — AFTER_OFFSET if offset is known, else TRIM_HORIZON."""
        if offset:
            resp = self.client.create_cursor(
                self.stream_ocid,
                oci.streaming.models.CreateCursorDetails(
                    partition=partition,
                    type="AFTER_OFFSET",
                    offset=int(offset),
                ),
            )
        else:
            resp = self.client.create_cursor(
                self.stream_ocid,
                oci.streaming.models.CreateCursorDetails(
                    partition=partition,
                    type="TRIM_HORIZON",
                ),
            )
        return resp.data.value

    def get_messages(self, cursor: str, limit: int = 100) -> Tuple[List[dict], Optional[str]]:
        """Fetch messages from stream. Returns (messages, next_cursor)."""
        resp = self.client.get_messages(
            self.stream_ocid, cursor, limit=limit
        )
        messages = []
        latest_offset = None
        for msg in resp.data:
            try:
                value = b64decode(msg.value).decode("utf-8")
            except Exception:
                value = msg.value
            messages.append({
                "key": msg.key,
                "value": value,
                "offset": str(msg.offset),
                "timestamp": str(msg.timestamp),
                "partition": msg.partition,
            })
            latest_offset = str(msg.offset)

        next_cursor = resp.headers.get("opc-next-cursor")
        return messages, next_cursor, latest_offset


# ── Enrichment ───────────────────────────────────────────────

def _enrich(raw_value: str) -> List[str]:
    """Enrich OCI log records with cloud-provider tag for Azure correlation.

    TODO: This is where you define how OCI logs are transformed before
    reaching Azure. Current behavior: inject cloudProvider=OCI tag.

    Consider:
      - Mapping OCI fields to Azure Common Event Format (CEF)
      - Preserving original structure for raw ingestion
      - Adding custom tags for Sentinel analytics rules
    """
    try:
        obj = json.loads(raw_value)
        if isinstance(obj, dict):
            obj["cloudProvider"] = "OCI"
            return [json.dumps(obj, separators=(",", ":"))]
        if isinstance(obj, list):
            results = []
            for record in obj:
                if isinstance(record, dict):
                    record["cloudProvider"] = "OCI"
                    results.append(json.dumps(record, separators=(",", ":")))
            return results if results else [raw_value]
    except (json.JSONDecodeError, TypeError):
        pass
    return [raw_value]


# ── Azure Event Hub Sender ───────────────────────────────────

class EventHubSender:
    """Send batches of log records to Azure Event Hub."""

    def __init__(self, connection_string: str, eventhub_name: str):
        self.producer = EventHubProducerClient.from_connection_string(
            conn_str=connection_string, eventhub_name=eventhub_name
        )

    def send_batch(self, payloads: List[str]) -> Tuple[int, int]:
        """Send payloads to Event Hub. Returns (sent, failed)."""
        if not payloads:
            return (0, 0)
        sent = failed = 0
        batch = self.producer.create_batch()
        for payload in payloads:
            try:
                batch.add(EventData(payload))
                sent += 1
            except ValueError:
                # Batch is full — send and start a new one
                if batch.size_in_bytes > 0:
                    self.producer.send_batch(batch)
                batch = self.producer.create_batch()
                try:
                    batch.add(EventData(payload))
                    sent += 1
                except Exception:
                    failed += 1
                    logging.error("Single event too large for Event Hub batch")
            except Exception as e:
                failed += 1
                logging.error(f"Failed to add event to batch: {e}")

        if batch.size_in_bytes > 0:
            self.producer.send_batch(batch)

        return (sent, failed)

    def close(self):
        self.producer.close()


# ── Azure Sentinel / Log Analytics Data Collector ────────────

class SentinelSender:
    """Send log records to Azure Sentinel via the Log Analytics Data Collector API."""

    API_VERSION = "2016-04-01"

    def __init__(self, workspace_id: str, shared_key: str, log_type: str = "OCILogs"):
        self.workspace_id = workspace_id
        self.shared_key = shared_key
        self.log_type = log_type

    def _build_signature(self, body: str, rfc1123_date: str) -> str:
        """Build HMAC-SHA256 authorization header for Data Collector API."""
        content_length = len(body)
        string_to_sign = (
            f"POST\n{content_length}\napplication/json\n"
            f"x-ms-date:{rfc1123_date}\n/api/logs"
        )
        decoded_key = b64decode(self.shared_key)
        encoded_hash = b64encode(
            hmac.new(decoded_key, string_to_sign.encode("utf-8"), digestmod=hashlib.sha256).digest()
        ).decode("utf-8")
        return f"SharedKey {self.workspace_id}:{encoded_hash}"

    def send_batch(self, payloads: List[str]) -> Tuple[int, int]:
        """POST a JSON array of records to Sentinel. Returns (sent, failed)."""
        if not payloads:
            return (0, 0)

        records = []
        for p in payloads:
            try:
                records.append(json.loads(p))
            except json.JSONDecodeError:
                records.append({"rawLog": p})

        body = json.dumps(records)
        rfc1123_date = datetime.datetime.utcnow().strftime("%a, %d %b %Y %H:%M:%S GMT")
        signature = self._build_signature(body, rfc1123_date)

        url = (
            f"https://{self.workspace_id}.ods.opinsights.azure.com"
            f"/api/logs?api-version={self.API_VERSION}"
        )
        headers = {
            "Content-Type": "application/json",
            "Authorization": signature,
            "Log-Type": self.log_type,
            "x-ms-date": rfc1123_date,
            "time-generated-field": "timestamp",
        }

        resp = requests.post(url, data=body, headers=headers, timeout=30)
        if 200 <= resp.status_code < 300:
            return (len(records), 0)
        else:
            logging.error(
                f"Sentinel API error: {resp.status_code} — {resp.text[:200]}"
            )
            return (0, len(records))


# ── Environment validation ───────────────────────────────────

def validate_env() -> Dict[str, str]:
    """Validate required environment variables and return config dict."""
    stream_ocid = os.getenv("OCI_STREAM_OCID")
    endpoint = os.getenv("OCI_MESSAGE_ENDPOINT")
    target_mode = os.getenv("TARGET_MODE", "eventhub").lower()

    if not stream_ocid or not endpoint:
        raise RuntimeError(
            "Missing OCI_STREAM_OCID or OCI_MESSAGE_ENDPOINT application settings"
        )

    config = {
        "stream_ocid": stream_ocid,
        "endpoint": endpoint,
        "target_mode": target_mode,
        "partition": os.getenv("OCI_STREAM_PARTITION", "0"),
    }

    if target_mode in ("eventhub", "both"):
        eh_conn = os.getenv("AZURE_EVENTHUB_CONNECTION_STRING")
        eh_name = os.getenv("AZURE_EVENTHUB_NAME")
        if not eh_conn or not eh_name:
            raise RuntimeError(
                "TARGET_MODE includes 'eventhub' but AZURE_EVENTHUB_CONNECTION_STRING "
                "or AZURE_EVENTHUB_NAME is missing"
            )
        config["eh_conn"] = eh_conn
        config["eh_name"] = eh_name

    if target_mode in ("sentinel", "both"):
        ws_id = os.getenv("AZURE_LOG_ANALYTICS_WORKSPACE_ID")
        ws_key = os.getenv("AZURE_LOG_ANALYTICS_SHARED_KEY")
        if not ws_id or not ws_key:
            raise RuntimeError(
                "TARGET_MODE includes 'sentinel' but AZURE_LOG_ANALYTICS_WORKSPACE_ID "
                "or AZURE_LOG_ANALYTICS_SHARED_KEY is missing"
            )
        config["ws_id"] = ws_id
        config["ws_key"] = ws_key
        config["log_type"] = os.getenv("AZURE_LOG_TYPE", "OCILogs")

    return config


# ── Main entry point ─────────────────────────────────────────

def main(timer) -> None:
    """Timer-triggered function: poll OCI Streaming and forward to Azure."""
    global _last_offset

    utc_now = datetime.datetime.utcnow().isoformat()
    if timer and hasattr(timer, "past_due") and timer.past_due:
        logging.warning(f"Timer is past due at {utc_now}")

    logging.info(f"OCI→Azure function triggered at {utc_now}")

    if not OCI_SDK_OK:
        logging.error("OCI SDK not available — aborting")
        return

    try:
        # Validate and load config
        env = validate_env()
        target_mode = env["target_mode"]
        logging.info(
            f"Config: target={target_mode} | stream={mask(env['stream_ocid'])} | "
            f"endpoint={mask(env['endpoint'])}"
        )

        # Build OCI consumer
        oci_cfg = get_oci_config_from_env()
        consumer = OciStreamConsumer(oci_cfg, env["endpoint"], env["stream_ocid"])

        # Create cursor (resume from last offset or start from beginning)
        cursor = consumer.create_cursor(
            partition=env["partition"], offset=_last_offset
        )
        logging.info(
            f"Cursor created (partition={env['partition']}, "
            f"offset={'TRIM_HORIZON' if not _last_offset else _last_offset})"
        )

        # Poll messages
        max_messages = int(os.getenv("MAX_MESSAGES_PER_POLL", DEFAULT_MAX_MESSAGES))
        messages, next_cursor, latest_offset = consumer.get_messages(
            cursor, limit=max_messages
        )

        if not messages:
            logging.info("No new messages on OCI Stream")
            return

        logging.info(f"Fetched {len(messages)} messages from OCI Stream")

        # Update offset for next invocation
        if latest_offset:
            _last_offset = latest_offset

        # Enrich records
        enriched: List[str] = []
        for msg in messages:
            enriched.extend(_enrich(msg["value"]))
        logging.info(f"Enriched into {len(enriched)} records")

        # ── Send to Event Hub ────────────────────────────────
        eh_sent = eh_failed = 0
        if target_mode in ("eventhub", "both"):
            if not EVENTHUB_SDK_OK:
                logging.error("Event Hub SDK not available — skipping Event Hub target")
            else:
                eh_sender = EventHubSender(env["eh_conn"], env["eh_name"])
                try:
                    eh_sent, eh_failed = eh_sender.send_batch(enriched)
                    logging.info(f"Event Hub: sent={eh_sent}, failed={eh_failed}")
                finally:
                    eh_sender.close()

        # ── Send to Sentinel ─────────────────────────────────
        sentinel_sent = sentinel_failed = 0
        if target_mode in ("sentinel", "both"):
            if not REQUESTS_OK:
                logging.error("requests library not available — skipping Sentinel target")
            else:
                sentinel = SentinelSender(
                    env["ws_id"], env["ws_key"], env.get("log_type", "OCILogs")
                )
                sentinel_sent, sentinel_failed = sentinel.send_batch(enriched)
                logging.info(
                    f"Sentinel: sent={sentinel_sent}, failed={sentinel_failed}"
                )

        # ── Summary ──────────────────────────────────────────
        total_sent = eh_sent + sentinel_sent
        total_failed = eh_failed + sentinel_failed
        logging.info(
            f"Poll complete: oci_messages={len(messages)}, enriched={len(enriched)}, "
            f"sent={total_sent}, failed={total_failed}"
        )

        if total_failed == 0 and total_sent > 0:
            logging.info("All records successfully forwarded to Azure")
        elif total_failed > 0:
            logging.warning(f"{total_failed} records failed to send")

    except Exception as e:
        logging.exception(f"OCI→Azure function error: {e}")
        raise
