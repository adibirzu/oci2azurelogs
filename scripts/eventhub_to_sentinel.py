#!/usr/bin/env python3
"""Forward OCI logs from Azure Event Hub to Microsoft Sentinel.

This script consumes events from an Azure Event Hub and forwards them
to a Log Analytics workspace (Microsoft Sentinel) via the HTTP Data
Collector API. It can run as a one-shot drain or as a continuous consumer.

Usage:
  # One-shot: drain all available events and exit
  python scripts/eventhub_to_sentinel.py

  # Continuous: keep consuming until Ctrl+C
  python scripts/eventhub_to_sentinel.py --continuous

  # Dry-run: read and display events without sending to Sentinel
  python scripts/eventhub_to_sentinel.py --dry-run

  # Override log type
  python scripts/eventhub_to_sentinel.py --log-type OCIFlowLogs

Environment variables (set in .env.local):
  AZURE_EVENTHUB_CONNECTION_STRING  Event Hub connection string (Listen)
  AZURE_EVENTHUB_NAME               Event Hub name
  AZURE_LOG_ANALYTICS_WORKSPACE_ID  Log Analytics Workspace ID
  AZURE_LOG_ANALYTICS_SHARED_KEY    Log Analytics primary/secondary key
  AZURE_LOG_TYPE                     Custom log table name (default: OCILogs)
"""

import argparse
import datetime
import hashlib
import hmac
import json
import os
import signal
import sys
import threading
import time
from base64 import b64decode, b64encode
from pathlib import Path
from typing import List, Tuple

import requests
from azure.eventhub import EventHubConsumerClient

# ── Colors ───────────────────────────────────────────────────────────
GREEN = "\033[92m"
RED = "\033[91m"
YELLOW = "\033[93m"
CYAN = "\033[96m"
RESET = "\033[0m"
BOLD = "\033[1m"


# ── Load .env.local ──────────────────────────────────────────────────
def load_env_file(path: str) -> None:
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
            if value.startswith("-----BEGIN"):
                lines = [value]
                for nl in f:
                    nl = nl.strip().strip("'\"")
                    lines.append(nl)
                    if "-----END" in nl:
                        break
                value = "\n".join(lines)
            os.environ.setdefault(key, value)


REPO_ROOT = Path(__file__).resolve().parent.parent
load_env_file(str(REPO_ROOT / ".env.local"))


# ── Sentinel Data Collector API ──────────────────────────────────────

class SentinelSender:
    """Send log records to Sentinel via the Log Analytics Data Collector API."""

    API_VERSION = "2016-04-01"

    def __init__(self, workspace_id: str, shared_key: str, log_type: str = "OCILogs"):
        self.workspace_id = workspace_id
        self.shared_key = shared_key
        self.log_type = log_type
        self.url = (
            f"https://{workspace_id}.ods.opinsights.azure.com"
            f"/api/logs?api-version={self.API_VERSION}"
        )

    def _build_signature(self, body: str, rfc1123_date: str) -> str:
        content_length = len(body)
        string_to_sign = (
            f"POST\n{content_length}\napplication/json\n"
            f"x-ms-date:{rfc1123_date}\n/api/logs"
        )
        decoded_key = b64decode(self.shared_key)
        encoded_hash = b64encode(
            hmac.new(
                decoded_key,
                string_to_sign.encode("utf-8"),
                digestmod=hashlib.sha256,
            ).digest()
        ).decode("utf-8")
        return f"SharedKey {self.workspace_id}:{encoded_hash}"

    def send(self, records: List[dict]) -> Tuple[int, int]:
        """POST a JSON array of records. Returns (sent, failed)."""
        if not records:
            return (0, 0)

        body = json.dumps(records)
        rfc1123_date = datetime.datetime.utcnow().strftime(
            "%a, %d %b %Y %H:%M:%S GMT"
        )
        signature = self._build_signature(body, rfc1123_date)

        headers = {
            "Content-Type": "application/json",
            "Authorization": signature,
            "Log-Type": self.log_type,
            "x-ms-date": rfc1123_date,
            "time-generated-field": "time",
        }

        resp = requests.post(self.url, data=body, headers=headers, timeout=30)
        if 200 <= resp.status_code < 300:
            return (len(records), 0)
        else:
            print(
                f"{RED}  Sentinel API error: {resp.status_code} — "
                f"{resp.text[:200]}{RESET}"
            )
            return (0, len(records))


# ── Event Hub consumer ───────────────────────────────────────────────

class EventHubDrainer:
    """Consume events from Event Hub and forward to Sentinel."""

    def __init__(
        self,
        conn_str: str,
        hub_name: str,
        sentinel: SentinelSender | None,
        dry_run: bool = False,
        batch_size: int = 50,
    ):
        self.consumer = EventHubConsumerClient.from_connection_string(
            conn_str=conn_str,
            consumer_group="$Default",
            eventhub_name=hub_name,
        )
        self.sentinel = sentinel
        self.dry_run = dry_run
        self.batch_size = batch_size
        self.buffer: List[dict] = []
        self.total_received = 0
        self.total_sent = 0
        self.total_failed = 0
        self._lock = threading.Lock()

    def _on_event(self, partition_context, event):
        if event is None:
            return

        body = event.body_as_str()
        self.total_received += 1

        try:
            record = json.loads(body)
        except json.JSONDecodeError:
            record = {"rawLog": body}

        if self.dry_run:
            provider = record.get("cloudProvider", "N/A")
            log_type = record.get("type", record.get("eventType", "unknown"))
            size = len(body)
            print(
                f"{CYAN}  [{self.total_received}]{RESET} "
                f"cloudProvider={provider} type={log_type} size={size}B"
            )
            preview = body[:120].replace("\n", " ")
            print(f"      {preview}{'...' if len(body) > 120 else ''}")
            return

        with self._lock:
            self.buffer.append(record)
            if len(self.buffer) >= self.batch_size:
                self._flush()

        partition_context.update_checkpoint(event)

    def _on_error(self, partition_context, error):
        print(f"{RED}  Partition error: {error}{RESET}")

    def _flush(self):
        if not self.buffer or not self.sentinel:
            return
        batch = list(self.buffer)
        self.buffer.clear()
        sent, failed = self.sentinel.send(batch)
        self.total_sent += sent
        self.total_failed += failed
        if sent > 0:
            print(
                f"{GREEN}  Sent {sent} record(s) to Sentinel{RESET} "
                f"(total: {self.total_sent})"
            )
        if failed > 0:
            print(f"{RED}  {failed} record(s) failed{RESET}")

    def drain(self, timeout: int = 30):
        """One-shot: consume all available events and exit."""
        print(f"\n{BOLD}Draining Event Hub → Sentinel (timeout: {timeout}s){RESET}\n")

        def receive():
            self.consumer.receive(
                on_event=self._on_event,
                on_error=self._on_error,
                starting_position="-1",
                max_wait_time=5,
            )

        t = threading.Thread(target=receive, daemon=True)
        t.start()
        t.join(timeout=timeout)
        self.consumer.close()

        # Flush remaining
        with self._lock:
            self._flush()

        self._print_summary()

    def run_continuous(self):
        """Continuous: keep consuming until interrupted."""
        print(f"\n{BOLD}Continuous Event Hub → Sentinel (Ctrl+C to stop){RESET}\n")

        stop_event = threading.Event()

        def on_signal(sig, frame):
            print(f"\n{YELLOW}  Stopping...{RESET}")
            stop_event.set()

        signal.signal(signal.SIGINT, on_signal)

        def receive():
            self.consumer.receive(
                on_event=self._on_event,
                on_error=self._on_error,
                starting_position="@latest",
                max_wait_time=10,
            )

        t = threading.Thread(target=receive, daemon=True)
        t.start()

        while not stop_event.is_set():
            stop_event.wait(timeout=10)
            with self._lock:
                self._flush()

        self.consumer.close()
        with self._lock:
            self._flush()
        self._print_summary()

    def _print_summary(self):
        print(f"\n{BOLD}Summary{RESET}")
        print(f"  Received:  {self.total_received}")
        if self.dry_run:
            print(f"  Mode:      dry-run (nothing sent)")
        else:
            print(f"  Sent:      {self.total_sent}")
            print(f"  Failed:    {self.total_failed}")


# ── CLI ──────────────────────────────────────────────────────────────

def main() -> int:
    parser = argparse.ArgumentParser(
        description="Forward OCI logs from Azure Event Hub to Sentinel"
    )
    parser.add_argument(
        "--continuous", action="store_true",
        help="Keep consuming (default: drain once and exit)",
    )
    parser.add_argument(
        "--dry-run", action="store_true",
        help="Read and display events without sending to Sentinel",
    )
    parser.add_argument(
        "--timeout", type=int, default=30,
        help="Drain timeout in seconds (default: 30, only for one-shot mode)",
    )
    parser.add_argument(
        "--log-type", default=None,
        help="Override AZURE_LOG_TYPE (Sentinel custom log table name)",
    )
    parser.add_argument(
        "--batch-size", type=int, default=50,
        help="Records per Sentinel API call (default: 50)",
    )
    args = parser.parse_args()

    # ── Validate env ─────────────────────────────────────────────
    conn_str = os.environ.get("AZURE_EVENTHUB_CONNECTION_STRING", "")
    hub_name = os.environ.get("AZURE_EVENTHUB_NAME", "")
    if not conn_str or not hub_name:
        print(f"{RED}Missing AZURE_EVENTHUB_CONNECTION_STRING or AZURE_EVENTHUB_NAME{RESET}")
        return 1

    sentinel = None
    if not args.dry_run:
        ws_id = os.environ.get("AZURE_LOG_ANALYTICS_WORKSPACE_ID", "")
        ws_key = os.environ.get("AZURE_LOG_ANALYTICS_SHARED_KEY", "")
        if not ws_id or not ws_key:
            print(
                f"{RED}Missing AZURE_LOG_ANALYTICS_WORKSPACE_ID or "
                f"AZURE_LOG_ANALYTICS_SHARED_KEY{RESET}"
            )
            print(f"{YELLOW}Use --dry-run to read events without Sentinel{RESET}")
            return 1
        log_type = args.log_type or os.environ.get("AZURE_LOG_TYPE", "OCILogs")
        sentinel = SentinelSender(ws_id, ws_key, log_type)
        print(f"{CYAN}  Sentinel target: {ws_id[:8]}... / {log_type}_CL{RESET}")

    print(f"{CYAN}  Event Hub: {hub_name}{RESET}")

    drainer = EventHubDrainer(
        conn_str, hub_name, sentinel,
        dry_run=args.dry_run, batch_size=args.batch_size,
    )

    if args.continuous:
        drainer.run_continuous()
    else:
        drainer.drain(timeout=args.timeout)

    return 0


if __name__ == "__main__":
    sys.exit(main())
