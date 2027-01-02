-- Owners renew the same route throughout an assignment. Use the peer directory settings.
ALTER TABLE {{KEYSPACE}}.{{TABLE_PARTITION_OWNERS}}
WITH compaction = { 'class': 'UnifiedCompactionStrategy', 'scaling_parameters': 'L10' }
 AND compression = { 'class': 'ZstdCompressor' };
