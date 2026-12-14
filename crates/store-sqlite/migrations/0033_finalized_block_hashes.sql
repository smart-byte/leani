-- The block hashes of a finalized batch committed as one compact interval,
-- 32 bytes per block from the interval's start, so a block inside it still
-- answers its own hash and its parent's.
CREATE TABLE IF NOT EXISTS finalized_block_hashes (
    instance TEXT NOT NULL,
    start_block INTEGER NOT NULL,
    end_block INTEGER NOT NULL,
    hashes BLOB NOT NULL CHECK(length(hashes) = 32 * (end_block - start_block + 1)),
    PRIMARY KEY (instance, start_block),
    FOREIGN KEY (instance, start_block)
        REFERENCES finalized_coverage_intervals(instance, start_block)
        ON DELETE CASCADE,
    CHECK(start_block <= end_block)
) WITHOUT ROWID, STRICT;

UPDATE node_meta SET value = X'00000021' WHERE key = 'schema_version';
