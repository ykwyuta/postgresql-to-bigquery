#!/usr/bin/env bash
set -euo pipefail

CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"
CONNECTORS_DIR="$(cd "$(dirname "$0")/../connectors" && pwd)"

wait_for_connect() {
  echo "Kafka Connect の起動を待っています..."
  local max_attempts=30
  local attempt=0
  until curl -sf "${CONNECT_URL}/connectors" > /dev/null 2>&1; do
    attempt=$((attempt + 1))
    if [[ $attempt -ge $max_attempts ]]; then
      echo "Error: Kafka Connect が起動しませんでした" >&2
      exit 1
    fi
    echo "  待機中... (${attempt}/${max_attempts})"
    sleep 5
  done
  echo "Kafka Connect が起動しました"
}

register_connector() {
  local config_file="$1"
  local name
  name=$(basename "$config_file" .json)

  echo "コネクタを登録中: ${name}"

  # 既存コネクタの確認
  if curl -sf "${CONNECT_URL}/connectors/${name}" > /dev/null 2>&1; then
    echo "  既存のコネクタを更新します: ${name}"
    curl -sf -X PUT \
      -H "Content-Type: application/json" \
      --data @<(jq '.config' "$config_file") \
      "${CONNECT_URL}/connectors/${name}/config" | jq .
  else
    echo "  新規コネクタを作成します: ${name}"
    curl -sf -X POST \
      -H "Content-Type: application/json" \
      --data @"$config_file" \
      "${CONNECT_URL}/connectors" | jq .
  fi
}

check_connector_status() {
  local name="$1"
  local status
  status=$(curl -sf "${CONNECT_URL}/connectors/${name}/status" | jq -r '.connector.state')
  echo "  ${name}: ${status}"
}

main() {
  wait_for_connect

  echo ""
  echo "=== コネクタを登録します ==="
  register_connector "${CONNECTORS_DIR}/postgres-source.json"
  register_connector "${CONNECTORS_DIR}/bigquery-sink.json"

  echo ""
  echo "=== コネクタのステータスを確認します ==="
  sleep 5
  check_connector_status "postgres-source"
  check_connector_status "bigquery-sink"

  echo ""
  echo "完了しました。Kafka Connect UI: ${CONNECT_URL}"
}

main "$@"
