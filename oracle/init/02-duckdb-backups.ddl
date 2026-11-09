ALTER SESSION SET CONTAINER = FREEPDB1;

CREATE TABLE landing.duckdb_backup (
    source_id VARCHAR2(255) NOT NULL,
    backup_id VARCHAR2(1000) NOT NULL,
    content BLOB NOT NULL,
    size_bytes NUMBER NOT NULL,
    sha256 CHAR(64) NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT duckdb_backup_pk PRIMARY KEY (source_id, backup_id)
);

CREATE INDEX landing.duckdb_backup_created_ix
    ON landing.duckdb_backup (source_id, created_at);
