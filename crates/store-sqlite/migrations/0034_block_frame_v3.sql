-- Block frame schema 3 adds a filter scope's slots and sampling, and the
-- hashes of the blocks a source sent no frame for. The same transaction
-- re-encodes the retained recent frames.
UPDATE node_meta SET value = X'00000022' WHERE key = 'schema_version';
