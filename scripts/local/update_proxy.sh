#!/usr/bin/env bash
set -euo pipefail

# Refreshes the LOCAL proxy lists (tin.proxy.txt, helium.proxy.txt) only.
# This script never writes to Infisical: publishing the lists to an
# environment is done by the owning operator, not by a developer command.
# The Webshare API token is read from the environment (ATOMI_WEBPROXY__API__TOKEN),
# never from a shared secret store write path.

token="${ATOMI_WEBPROXY__API__TOKEN:-}"
if [[ -z "${token}" ]]; then
  echo "❌ ATOMI_WEBPROXY__API__TOKEN is not set (export it from a read-only seed or fixture)"
  exit 1
fi

echo "⬇️ Retrieving proxy config from webshare..."
config="$(curl -fsS "https://proxy.webshare.io/api/v2/proxy/config/" -H "Authorization: Token ${token}")"
echo "✅ Proxy config retrieved"

echo "⬇️ Processing proxy config..."
proxy_token="$(echo "${config}" | jq -r '.proxy_list_download_token')"
echo "✅ Proxy token retrieved"

echo "⬇️ Downloading proxy list..."
./scripts/local/process_proxy.sh "https://proxy.webshare.io/api/v2/proxy/list/download/${proxy_token}/-/any/username/direct/-/"
echo "✅ Proxy lists written to ./tin.proxy.txt and ./helium.proxy.txt (gitignored)"
echo "ℹ️ Hand these files to the fleet operator to publish; this script does not upload them."
