-- Migration: create_message_cache
-- Timestamp: 20261202
-- Purpose: Provision the shared cache of Kafka records that the message
--          loader reads before it reads Kafka. {{TABLE_MESSAGE_CACHE}} holds
--          one row per record and codec format. The record's topic,
--          partition, and offset and the codec format are the partition key,
--          so every read is a single-row point read.
--
--          A row holds the record's key, timestamp, and source system, the
--          payload as the codec named in `format` encodes it, the producer's
--          trace context, and the record's request for handler results. A
--          NULL payload marks an excise record. A NULL `request` marks a
--          record without a request. The `result_request` type holds the
--          awaited subsystem names, the request id, the peer id, and the
--          deadline in Unix microseconds.
--
--          The payload column holds a tuple of the cell encoding and the
--          encoded bytes, so a payload always has its encoding. Encoding 1
--          marks raw bytes, and 4 marks Zstd. Zstd starts above 16 KiB,
--          Cassandra's compression chunk.
--
--          Every write carries a TTL, and Prosody issues no DELETE. A write
--          leaves an absent column unset, so it writes no tombstone. The only
--          tombstones come from TTL expiry, so a short gc_grace_seconds is
--          safe, as for the deduplication table. A write never changes a
--          stored value, and every row expires, so tiered UCS drops whole
--          expired SSTables. It looks for them every 300 seconds.
--
--          Each process sets its own TTL. Groups that read the same topic
--          share rows, so the longest TTL in use delays the drop of expired
--          SSTables and sets the disk use.
--
--          Later changes must only add columns or `result_request` fields,
--          and a reader must accept NULL in every added column or field.

CREATE TYPE {{KEYSPACE}}.result_request (
    awaited  frozen<list<text>>,
    id       uuid,
    peer     uuid,
    deadline bigint
);

CREATE TABLE {{KEYSPACE}}.{{TABLE_MESSAGE_CACHE}} (
    topic         text,
    partition     int,
    offset        bigint,
    format        text,
    key           text,
    timestamp     timestamp,
    source_system text,
    payload       tuple<smallint, blob>,
    request       frozen<result_request>,
    span          frozen<map<text, text>>,
    PRIMARY KEY ((topic, partition, offset, format))
) WITH compaction  = { 'class': 'UnifiedCompactionStrategy', 'expired_sstable_check_frequency_seconds': '300' }
  AND compression = { 'class': 'ZstdCompressor' }
  AND gc_grace_seconds = 86400;
