-- Migration: create_message_cache
-- Timestamp: 20261202
-- Purpose: Provision the shared cache of Kafka records that the message
--          loader reads before it reads Kafka. {{TABLE_MESSAGE_CACHE}} holds
--          one row per record and codec format. The record's topic,
--          partition, and offset are the partition key, so every read is a
--          single-row point read.
--
--          A row holds the record's key, timestamp, and source system, the
--          payload as the codec named in `format` encodes it, the producer's
--          trace context, and the record's request for handler results. A
--          NULL payload marks an excise record. A NULL `request` marks a
--          record without a request. The request holds the awaited subsystem
--          names, the request id, the peer id, and the deadline in Unix
--          microseconds.
--
--          The payload column holds a tuple of the cell encoding and the
--          encoded bytes, so a payload always has its encoding. Encoding 1
--          marks raw bytes, and 4 marks Zstd. Zstd starts above 16 KiB,
--          Cassandra's compression chunk.
--
--          Every write carries a TTL, and Prosody issues no DELETE. The only
--          tombstones come from TTL expiry, so a short gc_grace_seconds is
--          safe, as for the deduplication table. Later changes must only add
--          columns, and a reader must accept NULL in every added column.

CREATE TABLE {{KEYSPACE}}.{{TABLE_MESSAGE_CACHE}} (
    topic            text,
    partition        int,
    offset           bigint,
    key              text,
    timestamp        timestamp,
    source_system    text,
    format           text,
    payload          frozen<tuple<smallint, blob>>,
    request          frozen<tuple<frozen<list<text>>, uuid, uuid, bigint>>,
    span             frozen<map<text, text>>,
    PRIMARY KEY ((topic, partition, offset), format)
) WITH compression = { 'class': 'ZstdCompressor' }
   AND compaction = {
        'class': 'UnifiedCompactionStrategy',
        'scaling_parameters': 'T4',
        'expired_sstable_check_frequency_seconds': '300'
   }
   AND gc_grace_seconds = 86400;
