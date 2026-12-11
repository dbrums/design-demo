WHENEVER SQLERROR EXIT SQL.SQLCODE

ALTER SESSION SET CONTAINER = FREEPDB1;

CREATE TABLE reporting.publication_append_receipts (
    target_name VARCHAR2(128 CHAR) NOT NULL,
    batch_id VARCHAR2(256 CHAR) NOT NULL,
    PRIMARY KEY (target_name, batch_id)
);

EXIT
