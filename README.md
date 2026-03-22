# PostgreSQL → BigQuery データ同期サンプル

Confluent Platform (ローカル) と OSS コネクタを使って、PostgreSQL のデータを BigQuery にリアルタイム同期するサンプルです。
PostgreSQL からのデータ取得は **SQL ポーリング方式** (CDC なし) で行います。

## アーキテクチャ

```
PostgreSQL
    │
    │  JDBC Source Connector (SQL ポーリング / 10秒間隔)
    │  mode: timestamp+incrementing
    ▼
Kafka (Confluent Platform)
    │
    │  BigQuery Sink Connector (wepay/kafka-connect-bigquery)
    ▼
BigQuery
```

### 使用するコンポーネント

| コンポーネント | イメージ / ライセンス | 役割 |
|---|---|---|
| PostgreSQL 15 | `postgres:15` / PostgreSQL License | ソース DB |
| Apache Kafka | `confluentinc/cp-kafka:7.6.1` / Apache 2.0 | メッセージブローカー |
| ZooKeeper | `confluentinc/cp-zookeeper:7.6.1` / Apache 2.0 | Kafka コーディネーター |
| Schema Registry | `confluentinc/cp-schema-registry:7.6.1` / Confluent Community License | スキーマ管理 |
| Kafka Connect | `confluentinc/cp-kafka-connect:7.6.1` / Apache 2.0 | コネクタ実行基盤 |
| Confluent Control Center | `confluentinc/cp-enterprise-control-center:7.6.1` / Confluent License | 監視 UI |
| JDBC Source Connector | `confluentinc/kafka-connect-jdbc:10.7.4` / Apache 2.0 | PostgreSQL ポーリング |
| BigQuery Sink Connector | `wepay/kafka-connect-bigquery:2.5.2` / Apache 2.0 | BigQuery 書き込み |

> **注意**: Confluent Control Center は評価・開発用途向けの Confluent ライセンスです。
> 本番利用には [ライセンス条件](https://www.confluent.io/confluent-community-license/) を確認してください。
> Control Center が不要な場合は `docker-compose.yml` から該当サービスを削除できます。

## ファイル構成

```
.
├── docker-compose.yml
├── kafka-connect/
│   └── Dockerfile               # JDBC + BigQuery コネクタをインストール
├── postgres/
│   └── init.sql                 # サンプルテーブルと初期データ
├── connectors/
│   ├── postgres-source.json     # JDBC Source Connector 設定
│   └── bigquery-sink.json       # BigQuery Sink Connector 設定
├── scripts/
│   ├── register-connectors.sh   # コネクタ登録スクリプト
│   └── add-test-data.sh         # テストデータ追加スクリプト
└── secrets/
    └── gcp-credentials.json     # GCP サービスアカウントキー (要作成)
```

## 前提条件

- Docker Desktop または Docker Engine + Docker Compose v2
- GCP アカウント（BigQuery が有効化されていること）
- GCP サービスアカウント（後述の権限が必要）

### 必要な GCP 権限

サービスアカウントに以下の IAM ロールを付与してください。

| ロール | 用途 |
|---|---|
| `roles/bigquery.dataEditor` | テーブルへのデータ書き込み |
| `roles/bigquery.jobUser` | BigQuery ジョブの実行 |

## セットアップ手順

### 1. リポジトリのクローン

```bash
git clone <このリポジトリのURL>
cd postgresql-to-bigquery
```

### 2. GCP サービスアカウントキーの配置

GCP コンソール または `gcloud` CLI でサービスアカウントキー (JSON) を作成し、`secrets/` ディレクトリに配置します。

```bash
# gcloud CLI を使う場合
gcloud iam service-accounts keys create secrets/gcp-credentials.json \
    --iam-account=<サービスアカウントのメールアドレス>
```

> **セキュリティ上の注意**: `secrets/gcp-credentials.json` は `.gitignore` に追加され、
> リポジトリにコミットされないようにしてください（後述）。

### 3. BigQuery データセットの作成

BigQuery にデータを受け取るデータセットを作成します。

```bash
# gcloud CLI を使う場合
bq mk --location=asia-northeast1 YOUR_GCP_PROJECT_ID:YOUR_BIGQUERY_DATASET
```

または GCP コンソールの BigQuery UI から作成してください。

### 4. BigQuery Sink Connector 設定の編集

`connectors/bigquery-sink.json` を開き、以下の値を実際の環境に合わせて変更します。

```json
{
  "name": "bigquery-sink",
  "config": {
    ...
    "project": "YOUR_GCP_PROJECT_ID",       // ← GCP プロジェクト ID に変更
    "defaultDataset": "YOUR_BIGQUERY_DATASET", // ← データセット名に変更
    ...
  }
}
```

### 5. Docker イメージのビルドと起動

初回は Kafka Connect イメージのビルドに数分かかります。

```bash
docker compose build
docker compose up -d
```

全サービスの起動状態を確認します。

```bash
docker compose ps
```

すべてのサービスが `healthy` になるまで待ちます（目安: 2〜3分）。

```bash
# ログをリアルタイムで確認する場合
docker compose logs -f kafka-connect
```

### 6. コネクタの登録

```bash
bash scripts/register-connectors.sh
```

コネクタが `RUNNING` 状態になっていることを確認します。

```bash
# Source コネクタの状態
curl -s http://localhost:8083/connectors/postgres-source/status | jq .

# Sink コネクタの状態
curl -s http://localhost:8083/connectors/bigquery-sink/status | jq .
```

## 動作確認

### Kafka トピックへのメッセージ確認

```bash
docker exec broker kafka-console-consumer \
    --bootstrap-server localhost:9092 \
    --topic postgres.orders \
    --from-beginning \
    --max-messages 5
```

### BigQuery でのデータ確認

```bash
bq query --use_legacy_sql=false \
    'SELECT * FROM `YOUR_GCP_PROJECT_ID.YOUR_BIGQUERY_DATASET.postgres_orders` LIMIT 10'
```

> テーブル名は `sanitizeTopics: true` により、トピック名 `postgres.orders` → `postgres_orders` に変換されます。

### テストデータの追加

```bash
bash scripts/add-test-data.sh
```

約10秒後（ポーリング間隔）に Kafka 経由で BigQuery に同期されます。

### Confluent Control Center (監視 UI)

ブラウザで http://localhost:9021 を開きます。

- **Topics**: `postgres.orders` トピックのメッセージを確認
- **Connect**: コネクタのステータス・スループット確認
- **Consumer Groups**: コンシューマーのラグ確認

## ポーリングモードの説明

JDBC Source Connector は `mode: timestamp+incrementing` を使用しています。

| モード | 動作 | 適したケース |
|---|---|---|
| `incrementing` | `id` の増分のみ追跡（INSERT のみ検出） | 追記専用テーブル |
| `timestamp` | `updated_at` の変更を追跡（UPDATE も検出） | 更新があるテーブル |
| `timestamp+incrementing` | 両方を組み合わせ（推奨） | INSERT/UPDATE 両方検出 |
| `bulk` | 毎回全件取得 | 小規模・変更検知不要 |

> **注意**: DELETE は SQL ポーリングでは検出できません。
> DELETE を同期する場合は論理削除（`is_deleted` フラグ）を使用してください。

## カスタマイズ

### ポーリング間隔の変更

`connectors/postgres-source.json` の `poll.interval.ms` を変更します（単位: ミリ秒）。

```json
"poll.interval.ms": "30000"   // 30秒ごとにポーリング
```

### 複数テーブルの同期

`table.whitelist` にカンマ区切りでテーブルを追加します。

```json
"table.whitelist": "orders,products,customers"
```

各テーブルは `postgres.orders`, `postgres.products`, `postgres.customers` というトピックに書き込まれます。

### BigQuery Sink で複数トピックを受け取る

```json
"topics": "postgres.orders,postgres.products,postgres.customers"
```

## トラブルシューティング

### コネクタが FAILED になる場合

```bash
# エラーの詳細を確認
curl -s http://localhost:8083/connectors/postgres-source/status | jq .
curl -s http://localhost:8083/connectors/bigquery-sink/status | jq .

# Kafka Connect のログを確認
docker compose logs kafka-connect --tail=100
```

### BigQuery への書き込みに失敗する場合

1. `secrets/gcp-credentials.json` が正しく配置されているか確認
2. サービスアカウントに必要な IAM ロールが付与されているか確認
3. `connectors/bigquery-sink.json` のプロジェクト ID・データセット名が正しいか確認

### PostgreSQL に接続できない場合

```bash
# PostgreSQL の状態確認
docker compose ps postgres
docker compose logs postgres
```

### コネクタの再起動

```bash
curl -X POST http://localhost:8083/connectors/postgres-source/restart
curl -X POST http://localhost:8083/connectors/bigquery-sink/restart
```

## クリーンアップ

```bash
# コンテナとネットワークを停止・削除
docker compose down

# ボリューム（PostgreSQL データ）も含めて削除
docker compose down -v
```

## .gitignore の設定

サービスアカウントキーをリポジトリにコミットしないよう、`.gitignore` に追加してください。

```
secrets/gcp-credentials.json
```
