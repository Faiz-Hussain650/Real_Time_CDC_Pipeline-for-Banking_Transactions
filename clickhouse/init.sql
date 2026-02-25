-- Create a Kafka Engine Table to consume from the transactions-scored topic
CREATE TABLE IF NOT EXISTS transactions_scored_queue (
    transaction_id String,
    card_id String,
    user_id String,
    amount Float32,
    merchant_id String,
    transaction_time String,
    location String,
    is_fraud UInt8,
    fraud_score Float32,
    scoring_reason String
) ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:9092',
         kafka_topic_list = 'transactions-scored',
         kafka_group_name = 'clickhouse_group',
         kafka_format = 'JSONEachRow';

-- Create the destination table
CREATE TABLE IF NOT EXISTS transactions_scored (
    transaction_id String,
    card_id String,
    user_id String,
    amount Float32,
    merchant_id String,
    transaction_time String,
    location String,
    is_fraud UInt8,
    fraud_score Float32,
    scoring_reason String,
    inserted_at DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY transaction_id;

-- Create Materialized View to sync data from Kafka Engine to MergeTree table
CREATE MATERIALIZED VIEW IF NOT EXISTS transactions_scored_mv TO transactions_scored AS
SELECT * FROM transactions_scored_queue;
