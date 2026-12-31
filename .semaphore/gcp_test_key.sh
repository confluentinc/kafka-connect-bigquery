#!/usr/bin/env bash
# Short-lived GCP service account key for the integration tests.
#
#   bash .semaphore/gcp_test_key.sh mint     writes a new key to KCBQ_TEST_KEYFILE
#   bash .semaphore/gcp_test_key.sh revoke   revokes the Vault token, which makes Vault delete the key
#
# Run ". vault-setup --version v3 --role kafka-connect-bigquery" first.

set -euo pipefail

mint() {
  local response
  # The default lease is 1h, but the tests take longer than that.
  response="$(vault read -format=json stag/gcp/static-account/kafka-connect-bigquery-it/key ttl=3h)"
  # Vault shortens a lease without failing, so stop now instead of when the key expires mid-run.
  if ! jq -e '.lease_duration >= 7200' <<< "$response" > /dev/null; then
    echo "ERROR: the key lasts only $(jq -r '.lease_duration' <<< "$response")s" >&2
    return 1
  fi
  (umask 077 && jq -r '.data.private_key_data' <<< "$response" | base64 --decode > "$KCBQ_TEST_KEYFILE")
  echo "Created a key for $(jq -r '.client_email' "$KCBQ_TEST_KEYFILE")"

  # Google can refuse a new key for up to about a minute with "Invalid JWT Signature".
  export CLOUDSDK_CONFIG
  CLOUDSDK_CONFIG="$(mktemp -d)"
  for _ in $(seq 1 24); do
    if gcloud auth activate-service-account --key-file="$KCBQ_TEST_KEYFILE" --quiet > /dev/null 2>&1 \
        && gcloud auth print-access-token --quiet > /dev/null 2>&1; then
      echo "Google accepted the key"
      rm -rf "$CLOUDSDK_CONFIG"
      return 0
    fi
    sleep 5
  done
  rm -rf "$CLOUDSDK_CONFIG"
  echo "ERROR: Google still refused the key after 2 minutes" >&2
  return 1
}

revoke() {
  rm -f "$KCBQ_TEST_KEYFILE"
  vault token revoke -self
}

case "${1:-}" in
  mint) mint ;;
  revoke) revoke ;;
  *) echo "usage: $0 mint|revoke" >&2; exit 2 ;;
esac
