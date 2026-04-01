#!/usr/bin/env bash
# ─────────────────────────────────────────────────────────────
# setup_oci_to_azure.sh — Interactive setup for OCI→Azure log pipeline
#
# Collects OCI Streaming + Azure target configuration and writes .env.local
# ─────────────────────────────────────────────────────────────
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

source "$SCRIPT_DIR/lib/common.sh"

echo "╔══════════════════════════════════════════════════════════════╗"
echo "║           OCI Streaming → Azure  —  Setup Wizard            ║"
echo "╚══════════════════════════════════════════════════════════════╝"

# ── Prerequisites ────────────────────────────────────────────
require_cmd oci
require_cmd az

# Load existing values
load_env "$REPO_ROOT/.env.local"

# ── OCI Streaming source ────────────────────────────────────
echo ""
echo "── OCI Streaming Source ──────────────────────────────────"
OCI_STREAM_OCID=$(prompt_required "OCI Stream OCID" "${OCI_STREAM_OCID:-}")
OCI_MESSAGE_ENDPOINT=$(prompt_required "OCI Streaming message endpoint" "${OCI_MESSAGE_ENDPOINT:-}")
OCI_STREAM_PARTITION=$(prompt_default "Stream partition" "${OCI_STREAM_PARTITION:-0}")

echo ""
echo "── OCI API Signing Key ────────────────────────────────────"
OCI_USER_OCID=$(prompt_required "OCI User OCID" "${OCI_USER_OCID:-}")
OCI_FINGERPRINT=$(prompt_required "API key fingerprint" "${OCI_FINGERPRINT:-}")
OCI_TENANCY_OCID=$(prompt_required "OCI Tenancy OCID" "${OCI_TENANCY_OCID:-}")
OCI_REGION=$(prompt_default "OCI Region" "${OCI_REGION:-us-ashburn-1}")

echo ""
info "For the private key, paste the PEM content (single line with \\n) or leave blank to keep current."
OCI_KEY_CONTENT_INPUT=$(prompt_default "OCI private key content" "")
if [[ -n "$OCI_KEY_CONTENT_INPUT" ]]; then
  OCI_KEY_CONTENT="$OCI_KEY_CONTENT_INPUT"
fi

OCI_PASS_PHRASE=$(prompt_default "Key passphrase (blank if none)" "${OCI_PASS_PHRASE:-}")

# ── Target mode ──────────────────────────────────────────────
echo ""
echo "── Azure Target ─────────────────────────────────────────"
echo "  1) eventhub   — Azure Event Hub"
echo "  2) sentinel   — Azure Sentinel (Log Analytics Data Collector API)"
echo "  3) both       — Both Event Hub and Sentinel"
TARGET_MODE=$(prompt_default "Target mode" "${TARGET_MODE:-eventhub}")

if [[ "$TARGET_MODE" == "eventhub" || "$TARGET_MODE" == "both" ]]; then
  echo ""
  echo "── Azure Event Hub Target ───────────────────────────────"
  AZURE_EVENTHUB_CONNECTION_STRING=$(prompt_required "Event Hub connection string" "${AZURE_EVENTHUB_CONNECTION_STRING:-}")
  AZURE_EVENTHUB_NAME=$(prompt_required "Event Hub name" "${AZURE_EVENTHUB_NAME:-oci-logs}")
fi

if [[ "$TARGET_MODE" == "sentinel" || "$TARGET_MODE" == "both" ]]; then
  echo ""
  echo "── Azure Sentinel Target ────────────────────────────────"
  AZURE_LOG_ANALYTICS_WORKSPACE_ID=$(prompt_required "Log Analytics Workspace ID" "${AZURE_LOG_ANALYTICS_WORKSPACE_ID:-}")
  AZURE_LOG_ANALYTICS_SHARED_KEY=$(prompt_secret "Log Analytics shared key")
  AZURE_LOG_TYPE=$(prompt_default "Custom log type name" "${AZURE_LOG_TYPE:-OCILogs}")
fi

# ── Timer schedule ───────────────────────────────────────────
echo ""
TIMER_SCHEDULE=$(prompt_default "Timer schedule (NCRONTAB)" "${TIMER_SCHEDULE:-0 */1 * * * *}")

# ── Write .env.local ─────────────────────────────────────────
ENV_FILE="$REPO_ROOT/.env.local"
info "Writing configuration to $ENV_FILE"

update_env_var "OCI_STREAM_OCID" "$OCI_STREAM_OCID" "$ENV_FILE"
update_env_var "OCI_MESSAGE_ENDPOINT" "$OCI_MESSAGE_ENDPOINT" "$ENV_FILE"
update_env_var "OCI_STREAM_PARTITION" "$OCI_STREAM_PARTITION" "$ENV_FILE"
update_env_var "OCI_USER_OCID" "$OCI_USER_OCID" "$ENV_FILE"
update_env_var "OCI_FINGERPRINT" "$OCI_FINGERPRINT" "$ENV_FILE"
update_env_var "OCI_TENANCY_OCID" "$OCI_TENANCY_OCID" "$ENV_FILE"
update_env_var "OCI_REGION" "$OCI_REGION" "$ENV_FILE"
update_env_var "OCI_PASS_PHRASE" "$OCI_PASS_PHRASE" "$ENV_FILE"
update_env_var "TARGET_MODE" "$TARGET_MODE" "$ENV_FILE"
update_env_var "TIMER_SCHEDULE" "$TIMER_SCHEDULE" "$ENV_FILE"

if [[ -n "${OCI_KEY_CONTENT:-}" ]]; then
  update_env_var "OCI_KEY_CONTENT" "$OCI_KEY_CONTENT" "$ENV_FILE"
fi

if [[ "$TARGET_MODE" == "eventhub" || "$TARGET_MODE" == "both" ]]; then
  update_env_var "AZURE_EVENTHUB_CONNECTION_STRING" "$AZURE_EVENTHUB_CONNECTION_STRING" "$ENV_FILE"
  update_env_var "AZURE_EVENTHUB_NAME" "$AZURE_EVENTHUB_NAME" "$ENV_FILE"
fi

if [[ "$TARGET_MODE" == "sentinel" || "$TARGET_MODE" == "both" ]]; then
  update_env_var "AZURE_LOG_ANALYTICS_WORKSPACE_ID" "$AZURE_LOG_ANALYTICS_WORKSPACE_ID" "$ENV_FILE"
  update_env_var "AZURE_LOG_ANALYTICS_SHARED_KEY" "$AZURE_LOG_ANALYTICS_SHARED_KEY" "$ENV_FILE"
  update_env_var "AZURE_LOG_TYPE" "$AZURE_LOG_TYPE" "$ENV_FILE"
fi

ok "Configuration saved to $ENV_FILE"
echo ""
info "Next steps:"
echo "  1. Deploy the Azure Function:  scripts/deploy_function.sh"
echo "  2. Monitor logs in Azure Portal → Function App → Monitor"
