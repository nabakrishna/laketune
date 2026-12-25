#!/usr/bin/env bash
set -euo pipefail

POLARIS_BASE_URL="${POLARIS_HOST_URL:-http://localhost:8181}"
CATALOG_NAME="${POLARIS_CATALOG_NAME:-laketune_catalog}"
REALM="${POLARIS_REALM:-default-realm}"
BUCKET="${WAREHOUSE_BUCKET:-laketune-warehouse}"
S3_ENDPOINT="${SEAWEEDFS_S3_ENDPOINT:-http://seaweedfs:8333}"

TOKEN=$(python3 - <<'PY'
import json
import os
import urllib.parse
import urllib.request

base = os.environ.get("POLARIS_HOST_URL", "http://localhost:8181")
data = urllib.parse.urlencode({
    "grant_type": "client_credentials",
    "client_id": os.environ["POLARIS_CLIENT_ID"],
    "client_secret": os.environ["POLARIS_CLIENT_SECRET"],
    "scope": "PRINCIPAL_ROLE:ALL",
}).encode()

req = urllib.request.Request(
    f"{base}/api/catalog/v1/oauth/tokens",
    data=data,
    headers={"Content-Type": "application/x-www-form-urlencoded"},
    method="POST",
)
with urllib.request.urlopen(req, timeout=15) as resp:
    print(json.loads(resp.read().decode())["access_token"])
PY
)

echo "TOKEN_OK"

api_call() {
    local method="$1"
    local path="$2"
    local body="${3:-}"
    local resp_file
    resp_file=$(mktemp)
    local code
    if [[ -n "$body" ]]; then
        code=$(curl -sS -o "$resp_file" -w "%{http_code}" -X "$method" \
            "${POLARIS_BASE_URL}${path}" \
            -H "Authorization: Bearer ${TOKEN}" \
            -H "Polaris-Realm: ${REALM}" \
            -H "Content-Type: application/json" \
            -d "$body")
    else
        code=$(curl -sS -o "$resp_file" -w "%{http_code}" -X "$method" \
            "${POLARIS_BASE_URL}${path}" \
            -H "Authorization: Bearer ${TOKEN}" \
            -H "Polaris-Realm: ${REALM}")
    fi
    echo "${method} ${path} -> HTTP ${code}"
    cat "$resp_file"
    echo
    rm -f "$resp_file"
}

CATALOG_PAYLOAD=$(cat <<JSON
{
  "catalog": {
    "name": "${CATALOG_NAME}",
    "type": "INTERNAL",
    "readOnly": false,
    "properties": {
      "default-base-location": "s3://${BUCKET}/"
    },
    "storageConfigInfo": {
      "storageType": "S3",
      "allowedLocations": ["s3://${BUCKET}/"],
      "endpoint": "${S3_ENDPOINT}",
      "pathStyleAccess": true,
      "stsUnavailable": true,
      "region": "us-east-1"
    }
  }
}
JSON
)

api_call POST "/api/management/v1/catalogs" "$CATALOG_PAYLOAD"

api_call PUT "/api/management/v1/catalogs/${CATALOG_NAME}/catalog-roles/catalog_admin/grants" \
    '{"grant":{"type":"catalog","privilege":"CATALOG_MANAGE_CONTENT"}}'

api_call PUT "/api/management/v1/principal-roles/service_admin/catalog-roles/${CATALOG_NAME}" \
    '{"catalogRole":{"name":"catalog_admin"}}'

api_call GET "/api/management/v1/catalogs"
