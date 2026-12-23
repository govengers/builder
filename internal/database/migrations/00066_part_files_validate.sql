-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = 0; -- as 00010: the scan of a large runs table blocks no read or write

ALTER TABLE runs VALIDATE CONSTRAINT runs_part_files;
