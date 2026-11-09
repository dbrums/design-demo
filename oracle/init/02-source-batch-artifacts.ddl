ALTER SESSION SET CONTAINER = FREEPDB1;

CREATE TABLE landing.source_batch (
    source_id VARCHAR2(255) NOT NULL,
    batch_id VARCHAR2(255) NOT NULL,
    status VARCHAR2(20) NOT NULL,
    manifest_json CLOB,
    manifest_sha256 CHAR(64),
    record_count NUMBER,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    committed_at TIMESTAMP WITH TIME ZONE,
    CONSTRAINT source_batch_pk PRIMARY KEY (source_id, batch_id),
    CONSTRAINT source_batch_status_ck CHECK (status IN ('WRITING', 'COMMITTED')),
    CONSTRAINT source_batch_manifest_json_ck CHECK (manifest_json IS JSON)
);

CREATE TABLE landing.source_batch_file (
    source_id VARCHAR2(255) NOT NULL,
    batch_id VARCHAR2(255) NOT NULL,
    file_path VARCHAR2(1000) NOT NULL,
    artifact_role VARCHAR2(255) NOT NULL,
    content BLOB NOT NULL,
    size_bytes NUMBER NOT NULL,
    sha256 CHAR(64) NOT NULL,
    CONSTRAINT source_batch_file_pk
        PRIMARY KEY (source_id, batch_id, file_path),
    CONSTRAINT source_batch_file_batch_fk
        FOREIGN KEY (source_id, batch_id)
        REFERENCES landing.source_batch (source_id, batch_id)
        ON DELETE CASCADE
);
