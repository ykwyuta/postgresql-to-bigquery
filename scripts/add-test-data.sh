#!/usr/bin/env bash
# PostgreSQL にテストデータを追加してポーリングの動作を確認するスクリプト
set -euo pipefail

PGHOST="${PGHOST:-localhost}"
PGPORT="${PGPORT:-5432}"
PGDATABASE="${PGDATABASE:-mydb}"
PGUSER="${PGUSER:-myuser}"
PGPASSWORD="${PGPASSWORD:-mypassword}"

export PGPASSWORD

echo "テストデータを追加します..."

psql -h "$PGHOST" -p "$PGPORT" -U "$PGUSER" -d "$PGDATABASE" <<'SQL'
INSERT INTO orders (customer_id, product, quantity, amount, status) VALUES
    (10, 'New Product Z', 1, 99.99, 'pending');

SELECT id, product, amount, status, updated_at
FROM orders
ORDER BY updated_at DESC
LIMIT 5;
SQL

echo ""
echo "完了。次のポーリング間隔 (10秒) でKafkaに取り込まれ、BigQueryに転送されます。"
