#!/usr/bin/env bash
# ─────────────────────────────────────────────────────────────
# deploy_function.sh — Package and deploy the OCI→Azure function
#
# Creates a zip package and deploys to Azure Functions using az CLI.
# ─────────────────────────────────────────────────────────────
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

source "$SCRIPT_DIR/lib/common.sh"

echo "╔══════════════════════════════════════════════════════════════╗"
echo "║       OCI→Azure Function — Package & Deploy                 ║"
echo "╚══════════════════════════════════════════════════════════════╝"

require_cmd az
require_cmd zip

# Load config
load_env "$REPO_ROOT/.env.local"

FUNCTION_DIR="$REPO_ROOT/function/OCIStreamingToAzure"
ZIP_FILE="$REPO_ROOT/oci2azurelogs-function.zip"

# ── Package ──────────────────────────────────────────────────
info "Packaging function app..."
cd "$FUNCTION_DIR"

# Install dependencies
if [[ -f requirements.txt ]]; then
  info "Installing Python dependencies..."
  pip install --target .python_packages/lib/site-packages -r requirements.txt --quiet
fi

# Create zip (exclude dev files)
rm -f "$ZIP_FILE"
zip -r "$ZIP_FILE" . \
  -x ".venv/*" -x "__pycache__/*" -x "*.pyc" -x ".funcignore" \
  -x ".python_packages/*" -x "local.settings.json" -x ".git/*" \
  -x ".DS_Store"

ok "Package created: $ZIP_FILE"

cd "$REPO_ROOT"

# ── Deploy ───────────────────────────────────────────────────
FUNCTION_APP_NAME=$(prompt_required "Azure Function App name" "${FUNCTION_APP_NAME:-}")
RESOURCE_GROUP=$(prompt_required "Azure Resource Group" "${RESOURCE_GROUP:-}")

info "Deploying to $FUNCTION_APP_NAME in $RESOURCE_GROUP..."

az functionapp deployment source config-zip \
  --resource-group "$RESOURCE_GROUP" \
  --name "$FUNCTION_APP_NAME" \
  --src "$ZIP_FILE" \
  --build-remote true

ok "Function deployed successfully"

# ── Push app settings ────────────────────────────────────────
if prompt_yn "Push application settings from .env.local to Function App?"; then
  info "Pushing application settings..."

  declare -a SETTINGS_KEYS=(
    OCI_STREAM_OCID OCI_MESSAGE_ENDPOINT OCI_STREAM_PARTITION
    OCI_USER_OCID OCI_KEY_CONTENT OCI_PASS_PHRASE OCI_FINGERPRINT
    OCI_TENANCY_OCID OCI_REGION TARGET_MODE TIMER_SCHEDULE
    MAX_MESSAGES_PER_POLL MAX_BATCH_BYTES
  )

  # Add target-specific keys
  case "${TARGET_MODE:-eventhub}" in
    eventhub|both)
      SETTINGS_KEYS+=(AZURE_EVENTHUB_CONNECTION_STRING AZURE_EVENTHUB_NAME)
      ;;
  esac
  case "${TARGET_MODE:-eventhub}" in
    sentinel|both)
      SETTINGS_KEYS+=(AZURE_LOG_ANALYTICS_WORKSPACE_ID AZURE_LOG_ANALYTICS_SHARED_KEY AZURE_LOG_TYPE)
      ;;
  esac

  SETTINGS_ARGS=()
  for key in "${SETTINGS_KEYS[@]}"; do
    val="${!key:-}"
    if [[ -n "$val" ]]; then
      SETTINGS_ARGS+=("${key}=${val}")
    fi
  done

  if [[ ${#SETTINGS_ARGS[@]} -gt 0 ]]; then
    az functionapp config appsettings set \
      --resource-group "$RESOURCE_GROUP" \
      --name "$FUNCTION_APP_NAME" \
      --settings "${SETTINGS_ARGS[@]}" \
      --output none
    ok "Application settings pushed (${#SETTINGS_ARGS[@]} keys)"
  else
    warn "No settings to push"
  fi
fi

echo ""
ok "Deployment complete!"
info "Monitor: az functionapp log tail --name $FUNCTION_APP_NAME --resource-group $RESOURCE_GROUP"
