-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- When the files an ended run put through the server were taken to keep all of them under their
-- total (design B144). Such a run answers no other run that would be given its files.
ALTER TABLE run_files ADD COLUMN blobs_removed_at timestamptz;
