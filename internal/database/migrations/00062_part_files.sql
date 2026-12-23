-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '30s';

-- The files of a split run's part (B140): the outputs a part declares, or the inputs the closing
-- part is given. 1 MiB holds 1000 inputs with their longest names.
ALTER TABLE runs ADD COLUMN part_files jsonb;
-- The number of the files such a run held when it ended and one hash over them: an answer is taken
-- from it only while it holds the same.
ALTER TABLE runs ADD COLUMN files_manifest text;
ALTER TABLE runs ADD CONSTRAINT runs_part_files
    CHECK (part_files IS NULL OR (part IS NOT NULL AND pg_column_size(part_files) <= 2 * 1024 * 1024)) NOT VALID;
