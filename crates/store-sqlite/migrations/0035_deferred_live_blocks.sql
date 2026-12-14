-- The blocks a live lane set aside because what its reducer reads was not
-- available, each with its mapped delta, which applies once it is.
CREATE TABLE live_lane_deferred_blocks (
    instance TEXT NOT NULL
        REFERENCES processor_instances(instance) ON DELETE CASCADE,
    block_number INTEGER NOT NULL,
    block_hash BLOB NOT NULL CHECK (length(block_hash) = 32),
    encoded_delta BLOB NOT NULL,
    reason TEXT NOT NULL,
    deferred_at_unix_ms INTEGER NOT NULL,
    PRIMARY KEY (instance, block_number, block_hash)
) WITHOUT ROWID, STRICT;

-- What a lane paused at its gap waits for, in words.
ALTER TABLE live_lane_gaps ADD COLUMN detail TEXT;

UPDATE node_meta SET value = X'00000023' WHERE key = 'schema_version';
