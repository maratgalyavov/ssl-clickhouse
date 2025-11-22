CREATE DATABASE IF NOT EXISTS transactions_db;

USE transactions_db;

CREATE TABLE IF NOT EXISTS transactions_kafka (
    transaction_time String,
    merch String,
    cat_id String,
    amount Float64,
    name_1 String,
    name_2 String,
    gender String,
    street String,
    one_city String,
    us_state String,
    post_code String,
    lat Float64,
    lon Float64,
    population_city UInt32,
    jobs String,
    merchant_lat Float64,
    merchant_lon Float64,
    target UInt8
) ENGINE = Kafka()
SETTINGS
    kafka_broker_list = 'kafka:29092',
    kafka_topic_list = 'transactions',
    kafka_group_name = 'clickhouse_consumer_group',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 4,
    kafka_max_block_size = 1048576;

CREATE TABLE IF NOT EXISTS transactions (
    transaction_time DateTime,
    merch String,
    cat_id String,
    amount Float64,
    name_1 String,
    name_2 String,
    gender String,
    street String,
    one_city String,
    us_state String,
    post_code String,
    lat Float64,
    lon Float64,
    population_city UInt32,
    jobs String,
    merchant_lat Float64,
    merchant_lon Float64,
    target UInt8,
    INDEX idx_state_cat (us_state, cat_id) TYPE bloom_filter GRANULARITY 1,
    INDEX idx_amount (amount) TYPE minmax GRANULARITY 3
) ENGINE = MergeTree()
ORDER BY (us_state, cat_id, transaction_time)
PARTITION BY toYYYYMM(transaction_time)
SETTINGS
    index_granularity = 8192,
    merge_with_ttl_timeout = 86400;

CREATE MATERIALIZED VIEW IF NOT EXISTS transactions_mv TO transactions AS
SELECT
    parseDateTimeBestEffort(transaction_time) as transaction_time,
    merch,
    cat_id,
    amount,
    name_1,
    name_2,
    gender,
    street,
    one_city,
    us_state,
    post_code,
    lat,
    lon,
    population_city,
    jobs,
    merchant_lat,
    merchant_lon,
    target
FROM transactions_kafka;

