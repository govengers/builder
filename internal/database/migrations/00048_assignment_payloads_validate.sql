-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- 00047's check, validated apart so its scan takes no lock that blocks writes.
ALTER TABLE assignments VALIDATE CONSTRAINT assignments_payload;
