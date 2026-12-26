-- Each statement is one step of the migration. docs/storage-shared.md describes the tables.

ALTER TABLE task ADD COLUMN delay_ms bigint;

ALTER TABLE pool
  ADD COLUMN rate_slots int,
  ADD COLUMN rate_ms    bigint,
  ADD COLUMN rate_until bigint;

CREATE TABLE IF NOT EXISTS pool_rate (
  pool_no  bigint NOT NULL,
  began_at bigint NOT NULL,
  slots    int    NOT NULL,
  PRIMARY KEY (pool_no, began_at)
) ENGINE = InnoDB DEFAULT CHARACTER SET ascii COLLATE ascii_bin;
