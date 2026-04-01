#!/usr/bin/env python3
"""Quick validation of OCI API credentials and streaming connectivity."""

import os
import sys

# Allow running from repo root with .env.local
try:
    from dotenv import load_dotenv
    load_dotenv(os.path.join(os.path.dirname(__file__), "..", ".env.local"))
except ImportError:
    pass

import oci


def main() -> int:
    print("Testing OCI credentials and stream access...\n")

    # Build config from env
    required = ["OCI_USER_OCID", "OCI_KEY_CONTENT", "OCI_FINGERPRINT",
                "OCI_TENANCY_OCID", "OCI_REGION"]
    missing = [k for k in required if not os.getenv(k)]
    if missing:
        print(f"Missing environment variables: {', '.join(missing)}")
        return 1

    # Import the parse_key helper
    sys.path.insert(0, os.path.join(
        os.path.dirname(__file__), "..", "function", "OCIStreamingToAzure"
    ))
    from oci_to_azure import parse_key

    config = {
        "user": os.environ["OCI_USER_OCID"],
        "key_content": parse_key(os.environ["OCI_KEY_CONTENT"]),
        "pass_phrase": os.environ.get("OCI_PASS_PHRASE", ""),
        "fingerprint": os.environ["OCI_FINGERPRINT"],
        "tenancy": os.environ["OCI_TENANCY_OCID"],
        "region": os.environ["OCI_REGION"],
    }

    try:
        oci.config.validate_config(config)
        print("OCI config validated")
    except Exception as e:
        print(f"Config validation failed: {e}")
        return 1

    # Test stream access
    stream_ocid = os.getenv("OCI_STREAM_OCID")
    endpoint = os.getenv("OCI_MESSAGE_ENDPOINT")
    if not stream_ocid or not endpoint:
        print("OCI_STREAM_OCID or OCI_MESSAGE_ENDPOINT not set — skipping stream test")
        return 0

    try:
        client = oci.streaming.StreamClient(config, service_endpoint=endpoint)
        partition = os.getenv("OCI_STREAM_PARTITION", "0")
        cursor_resp = client.create_cursor(
            stream_ocid,
            oci.streaming.models.CreateCursorDetails(
                partition=partition, type="TRIM_HORIZON"
            ),
        )
        print(f"Stream cursor created successfully (partition={partition})")

        msgs_resp = client.get_messages(stream_ocid, cursor_resp.data.value, limit=1)
        count = len(msgs_resp.data) if msgs_resp.data else 0
        print(f"Stream accessible — {count} message(s) available")
    except oci.exceptions.ServiceError as e:
        print(f"OCI API error: {e.message}")
        return 1

    print("\nAll checks passed!")
    return 0


if __name__ == "__main__":
    sys.exit(main())
