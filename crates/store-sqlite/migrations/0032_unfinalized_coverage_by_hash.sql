-- Only coverage that finality has not reached is looked up by hash. History
-- commits finalized, and a hash-keyed entry for each of its blocks took a
-- random page in every commit. Finalized is stored as 3 since Confirmed took
-- 2, so the index holds every finality below it.
DROP INDEX IF EXISTS processor_coverage_by_hash;
DROP INDEX IF EXISTS finalized_coverage_segments_by_hash;
CREATE INDEX IF NOT EXISTS processor_coverage_unfinalized_by_hash
    ON processor_coverage(instance, block_hash)
    WHERE finality < 3;

UPDATE node_meta SET value = X'00000020' WHERE key = 'schema_version';
