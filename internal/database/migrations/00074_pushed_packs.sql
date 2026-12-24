-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- pushed_packs holds, for a while, the bodies of the pushes standbys may have to replay (design
-- B167): one header per run, written in the transaction that queues the run or keeps its push for
-- a count, over the chunks of one receive. parent is the commit the body leaves out, '' where it
-- brings the queued commit whole. No reference to runs: the rows are swept by age.
CREATE TABLE pushed_packs (
    run_id     uuid PRIMARY KEY,
    project_id uuid NOT NULL,
    receive_id uuid NOT NULL,
    tip        text NOT NULL,
    tree       text NOT NULL,
    parent     text NOT NULL,
    chunks     bigint NOT NULL CHECK (chunks > 0),
    bytes      bigint NOT NULL CHECK (bytes > 0),
    sha256     bytea NOT NULL CHECK (octet_length(sha256) = 32),
    created_at timestamptz NOT NULL DEFAULT now()
);

-- The chunks of a receive, written while the push streams; those no header names are swept.
CREATE TABLE pushed_pack_chunks (
    receive_id uuid NOT NULL,
    number     bigint NOT NULL CHECK (number >= 0),
    body       bytea NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (receive_id, number)
);

-- A pack is compressed already.
ALTER TABLE pushed_pack_chunks ALTER COLUMN body SET STORAGE EXTERNAL;

-- A run that ends while it waits, refused or cancelled, was never queued: its tree is no base, so
-- its push goes with it, whichever way it ended. A queued run's push stays for the sweep: other
-- pushes lean on its base.
-- +goose StatementBegin
CREATE FUNCTION builder_forget_pushed_pack() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM pushed_packs WHERE run_id = NEW.id;
    RETURN NULL;
END
$$;
-- +goose StatementEnd
CREATE TRIGGER runs_refused_pushed_pack AFTER UPDATE OF state ON runs FOR EACH ROW
    WHEN (OLD.state = 'waiting' AND NEW.state IN ('finished', 'cancelled'))
    EXECUTE FUNCTION builder_forget_pushed_pack();
