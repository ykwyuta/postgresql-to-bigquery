FROM confluentinc/cp-kafka-connect:7.6.1

# Install JDBC Source Connector (OSS - Apache 2.0)
RUN confluent-hub install --no-prompt confluentinc/kafka-connect-jdbc:10.7.4

# Install BigQuery Sink Connector
# wepay/kafka-connect-bigquery は 2020年末に Confluent 社へ移管済み。
# GitHub リポジトリ: https://github.com/confluentinc/kafka-connect-bigquery
# Confluent Hub のパッケージ ID は wepay/ のまま維持されている。
# ライセンス: Confluent Community License
RUN confluent-hub install --no-prompt wepay/kafka-connect-bigquery:2.6.0

# Install PostgreSQL JDBC driver
RUN curl -fsSL \
    https://jdbc.postgresql.org/download/postgresql-42.7.3.jar \
    -o /usr/share/confluent-hub-components/confluentinc-kafka-connect-jdbc/lib/postgresql-42.7.3.jar
