FROM confluentinc/cp-kafka-connect:7.6.1

# Install JDBC Source Connector (OSS - Apache 2.0)
RUN confluent-hub install --no-prompt confluentinc/kafka-connect-jdbc:10.7.4

# Install BigQuery Sink Connector (OSS - Apache 2.0)
RUN confluent-hub install --no-prompt wepay/kafka-connect-bigquery:2.5.2

# Install PostgreSQL JDBC driver
RUN curl -fsSL \
    https://jdbc.postgresql.org/download/postgresql-42.7.3.jar \
    -o /usr/share/confluent-hub-components/confluentinc-kafka-connect-jdbc/lib/postgresql-42.7.3.jar
