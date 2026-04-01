#!/usr/bin/env python3
"""End-to-end test: OCI Streaming → Enrich → Azure Event Hub.

Runs outside Azure Functions runtime to validate the full pipeline locally.
"""

import json
import os
import sys
import time
from base64 import b64decode
from pathlib import Path
from typing import Optional

# ── Load .env.local ──────────────────────────────────────────────────
def load_env_file(path: str) -> None:
    """Simple .env loader (no dotenv dependency needed)."""
    if not os.path.exists(path):
        return
    with open(path) as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, _, value = line.partition("=")
            key = key.strip()
            value = value.strip().strip("'\"")
            # Handle multiline values (PEM keys)
            if value.startswith("-----BEGIN"):
                lines = [value]
                for next_line in f:
                    next_line = next_line.strip().strip("'\"")
                    lines.append(next_line)
                    if "-----END" in next_line:
                        break
                value = "\n".join(lines)
            os.environ.setdefault(key, value)


REPO_ROOT = Path(__file__).resolve().parent.parent
load_env_file(str(REPO_ROOT / ".env.local"))

# Add function code to path
sys.path.insert(0, str(REPO_ROOT / "function" / "OCIStreamingToAzure"))

import oci
from oci.streaming.models import CreateCursorDetails

# ── Colors ───────────────────────────────────────────────────────────
GREEN = "\033[92m"
RED = "\033[91m"
YELLOW = "\033[93m"
CYAN = "\033[96m"
RESET = "\033[0m"
BOLD = "\033[1m"

def ok(msg: str) -> None:
    print(f"{GREEN}  PASS{RESET} {msg}")

def fail(msg: str) -> None:
    print(f"{RED}  FAIL{RESET} {msg}")

def info(msg: str) -> None:
    print(f"{CYAN}  INFO{RESET} {msg}")

def warn(msg: str) -> None:
    print(f"{YELLOW}  WARN{RESET} {msg}")

def section(title: str) -> None:
    print(f"\n{BOLD}{'='*60}{RESET}")
    print(f"{BOLD}  {title}{RESET}")
    print(f"{BOLD}{'='*60}{RESET}\n")


# ── Step 1: Validate Environment ────────────────────────────────────
def test_env() -> bool:
    section("Step 1: Validate Environment Variables")
    required = [
        "OCI_STREAM_OCID", "OCI_MESSAGE_ENDPOINT", "OCI_USER_OCID",
        "OCI_KEY_CONTENT", "OCI_FINGERPRINT", "OCI_TENANCY_OCID", "OCI_REGION",
    ]
    missing = [k for k in required if not os.environ.get(k)]
    if missing:
        fail(f"Missing OCI vars: {', '.join(missing)}")
        return False
    ok("All OCI environment variables present")

    target_mode = os.environ.get("TARGET_MODE", "eventhub")
    info(f"TARGET_MODE = {target_mode}")

    if target_mode in ("eventhub", "both"):
        eh_vars = ["AZURE_EVENTHUB_CONNECTION_STRING", "AZURE_EVENTHUB_NAME"]
        missing_eh = [k for k in eh_vars if not os.environ.get(k)]
        if missing_eh:
            fail(f"Missing Event Hub vars: {', '.join(missing_eh)}")
            return False
        ok(f"Event Hub target configured: {os.environ['AZURE_EVENTHUB_NAME']}")

    return True


# ── Step 2: Test OCI Credentials ────────────────────────────────────
def build_oci_config() -> dict:
    """Build OCI config from env vars, handling the PEM key parsing."""
    from oci_to_azure import parse_key
    return {
        "user": os.environ["OCI_USER_OCID"],
        "key_content": parse_key(os.environ["OCI_KEY_CONTENT"]),
        "pass_phrase": os.environ.get("OCI_PASS_PHRASE", ""),
        "fingerprint": os.environ["OCI_FINGERPRINT"],
        "tenancy": os.environ["OCI_TENANCY_OCID"],
        "region": os.environ["OCI_REGION"],
    }


def test_oci_credentials() -> Optional[dict]:
    section("Step 2: Validate OCI Credentials")
    try:
        config = build_oci_config()
        oci.config.validate_config(config)
        ok("OCI config validated")
        return config
    except Exception as e:
        fail(f"OCI config validation failed: {e}")
        return None


# ── Step 3: Read from OCI Stream ────────────────────────────────────
def test_oci_stream_read(config: dict) -> list:
    section("Step 3: Read Messages from OCI Stream")

    stream_ocid = os.environ["OCI_STREAM_OCID"]
    endpoint = os.environ["OCI_MESSAGE_ENDPOINT"]
    partition = os.environ.get("OCI_STREAM_PARTITION", "0")

    info(f"Stream: ...{stream_ocid[-20:]}")
    info(f"Endpoint: {endpoint}")
    info(f"Partition: {partition}")

    try:
        client = oci.streaming.StreamClient(config, service_endpoint=endpoint)

        # Create TRIM_HORIZON cursor to read from beginning
        cursor_resp = client.create_cursor(
            stream_ocid,
            CreateCursorDetails(partition=partition, type="TRIM_HORIZON"),
        )
        cursor = cursor_resp.data.value
        ok("Cursor created (TRIM_HORIZON)")

        # Read messages
        msgs_resp = client.get_messages(stream_ocid, cursor, limit=10)
        messages = msgs_resp.data if msgs_resp.data else []
        msg_count = len(messages)

        if msg_count == 0:
            warn("No messages on stream (stream may be empty or retention expired)")
            return []

        ok(f"Read {msg_count} message(s) from OCI Stream")

        # Decode and display samples
        decoded = []
        for i, msg in enumerate(messages[:3]):
            try:
                value = b64decode(msg.value).decode("utf-8")
            except Exception:
                value = msg.value

            decoded.append({
                "offset": str(msg.offset),
                "value": value,
                "timestamp": str(msg.timestamp),
                "partition": msg.partition,
            })

            # Show preview
            preview = value[:120].replace("\n", " ")
            info(f"  [{i}] offset={msg.offset} size={len(value)}B")
            info(f"      {preview}{'...' if len(value) > 120 else ''}")

        if msg_count > 3:
            info(f"  ... and {msg_count - 3} more message(s)")

        return decoded

    except oci.exceptions.ServiceError as e:
        fail(f"OCI API error: {e.status} — {e.message}")
        return []
    except Exception as e:
        fail(f"OCI Stream read error: {e}")
        return []


# ── Step 4: Enrich Messages ─────────────────────────────────────────
def test_enrichment(messages: list) -> list:
    section("Step 4: Enrich Messages")

    if not messages:
        warn("No messages to enrich (skipping)")
        return []

    from oci_to_azure import _enrich

    enriched = []
    for msg in messages:
        records = _enrich(msg["value"])
        enriched.extend(records)

    ok(f"Enriched {len(messages)} messages into {len(enriched)} records")

    # Verify enrichment
    for i, record in enumerate(enriched[:2]):
        try:
            obj = json.loads(record)
            has_tag = obj.get("cloudProvider") == "OCI"
            if has_tag:
                ok(f"  [{i}] cloudProvider=OCI tag present")
            else:
                warn(f"  [{i}] cloudProvider tag missing (non-JSON record?)")
            preview = record[:100]
            info(f"      {preview}{'...' if len(record) > 100 else ''}")
        except json.JSONDecodeError:
            info(f"  [{i}] Non-JSON record: {record[:80]}")

    return enriched


# ── Step 5: Send to Azure Event Hub ─────────────────────────────────
def test_eventhub_send(records: list) -> bool:
    section("Step 5: Send to Azure Event Hub")

    if not records:
        warn("No records to send (skipping)")
        return False

    conn_str = os.environ.get("AZURE_EVENTHUB_CONNECTION_STRING", "")
    hub_name = os.environ.get("AZURE_EVENTHUB_NAME", "")

    if not conn_str or not hub_name:
        fail("Event Hub connection string or name not set")
        return False

    info(f"Target Event Hub: {hub_name}")
    info(f"Records to send: {len(records)}")

    try:
        from azure.eventhub import EventHubProducerClient, EventData

        # First check if the Event Hub exists; if not, we might need to create it
        producer = EventHubProducerClient.from_connection_string(
            conn_str=conn_str, eventhub_name=hub_name
        )

        sent = 0
        failed = 0

        try:
            batch = producer.create_batch()
            for record in records:
                try:
                    batch.add(EventData(record))
                    sent += 1
                except ValueError:
                    # Batch full — send and create new
                    if batch.size_in_bytes > 0:
                        producer.send_batch(batch)
                        info(f"  Flushed batch ({sent} events)")
                    batch = producer.create_batch()
                    batch.add(EventData(record))
                    sent += 1

            if batch.size_in_bytes > 0:
                producer.send_batch(batch)

            ok(f"Sent {sent} records to Event Hub '{hub_name}'")
            if failed > 0:
                warn(f"{failed} records failed")
            return sent > 0

        finally:
            producer.close()

    except Exception as e:
        error_msg = str(e)
        if "ManagementError" in error_msg or "not found" in error_msg.lower():
            fail(f"Event Hub '{hub_name}' may not exist. Create it first:")
            info(f"  az eventhubs eventhub create --name {hub_name} "
                 f"--namespace-name ocitests --resource-group StreamingLogsOCI_group")
        else:
            fail(f"Event Hub send error: {e}")
        return False


# ── Step 6: Verify (read back from Event Hub) ───────────────────────
def test_eventhub_readback() -> bool:
    section("Step 6: Verify — Read Back from Event Hub")

    conn_str = os.environ.get("AZURE_EVENTHUB_CONNECTION_STRING", "")
    hub_name = os.environ.get("AZURE_EVENTHUB_NAME", "")

    if not conn_str or not hub_name:
        warn("Skipping readback — no Event Hub configured")
        return False

    try:
        from azure.eventhub import EventHubConsumerClient

        consumer = EventHubConsumerClient.from_connection_string(
            conn_str=conn_str,
            consumer_group="$Default",
            eventhub_name=hub_name,
        )

        received = []
        deadline = time.time() + 15  # 15 second timeout

        def on_event(partition_context, event):
            if event:
                body = event.body_as_str()
                received.append(body)
                partition_context.update_checkpoint(event)

        def on_error(partition_context, error):
            warn(f"  Partition error: {error}")

        info("Listening for events (15s timeout)...")

        try:
            import threading
            def receive():
                consumer.receive(
                    on_event=on_event,
                    on_error=on_error,
                    starting_position="-1",  # from beginning
                    max_wait_time=5,
                )

            t = threading.Thread(target=receive, daemon=True)
            t.start()
            t.join(timeout=15)
        finally:
            consumer.close()

        if received:
            ok(f"Received {len(received)} event(s) back from Event Hub")
            # Check for OCI enrichment
            for i, body in enumerate(received[:3]):
                try:
                    obj = json.loads(body)
                    provider = obj.get("cloudProvider", "N/A")
                    info(f"  [{i}] cloudProvider={provider} | size={len(body)}B")
                except json.JSONDecodeError:
                    info(f"  [{i}] Non-JSON: {body[:60]}...")
            return True
        else:
            warn("No events received within timeout (may need more time for first-time consumer)")
            info("This is expected if the Event Hub was just created or has no prior checkpoint")
            return False

    except Exception as e:
        fail(f"Event Hub readback error: {e}")
        return False


# ── Main ─────────────────────────────────────────────────────────────
def main() -> int:
    print(f"\n{BOLD}OCI → Azure E2E Test{RESET}")
    print(f"{'='*60}\n")

    results = {}

    # Step 1: Environment
    if not test_env():
        return 1
    results["env"] = True

    # Step 2: OCI Credentials
    config = test_oci_credentials()
    if not config:
        return 1
    results["oci_creds"] = True

    # Step 3: Read from OCI Stream
    messages = test_oci_stream_read(config)
    results["oci_read"] = len(messages) > 0

    # Step 4: Enrich
    enriched = test_enrichment(messages)
    results["enrich"] = len(enriched) > 0

    # Step 5: Send to Event Hub
    if enriched:
        results["eh_send"] = test_eventhub_send(enriched)
    else:
        warn("\nSkipping Event Hub send — no enriched records")
        results["eh_send"] = False

    # Step 6: Readback verification
    if results.get("eh_send"):
        results["eh_readback"] = test_eventhub_readback()
    else:
        results["eh_readback"] = False

    # ── Summary ──────────────────────────────────────────────────────
    section("Test Summary")
    all_pass = True
    for step, passed in results.items():
        status = f"{GREEN}PASS{RESET}" if passed else f"{YELLOW}SKIP{RESET}" if step in ("eh_readback",) and not results.get("eh_send") else f"{RED}FAIL{RESET}"
        if not passed and step not in ("eh_readback",):
            all_pass = False
        print(f"  {status}  {step}")

    print()
    if all_pass:
        print(f"{GREEN}{BOLD}  All critical tests passed!{RESET}")
    elif results.get("eh_send"):
        print(f"{YELLOW}{BOLD}  Pipeline working — readback may need more time{RESET}")
    else:
        print(f"{RED}{BOLD}  Some tests failed — check output above{RESET}")

    return 0 if all_pass or results.get("eh_send") else 1


if __name__ == "__main__":
    sys.exit(main())
