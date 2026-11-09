#!/usr/bin/env bash
set -euo pipefail

sqlplus -s / as sysdba <<SQL
WHENEVER SQLERROR EXIT SQL.SQLCODE
ALTER SESSION SET CONTAINER = FREEPDB1;

CREATE USER control IDENTIFIED BY "${ORACLE_CONTROL_PASSWORD}";
CREATE USER landing IDENTIFIED BY "${ORACLE_LANDING_PASSWORD}";
CREATE USER reporting IDENTIFIED BY "${ORACLE_REPORTING_PASSWORD}";

GRANT CREATE SESSION, CREATE TABLE, CREATE VIEW TO control;
GRANT CREATE SESSION, CREATE TABLE, CREATE VIEW TO landing;
GRANT CREATE SESSION, CREATE TABLE, CREATE VIEW TO reporting;
GRANT UNLIMITED TABLESPACE TO control, landing, reporting;

@/container-entrypoint-initdb.d/02-source-batch-artifacts.ddl

CREATE TABLE control.source_checkpoint (
    source_id VARCHAR2(255) PRIMARY KEY,
    recovery_class CHAR(1) NOT NULL,
    cursor_value VARCHAR2(1000),
    last_batch_id VARCHAR2(255),
    batch_status VARCHAR2(20) NOT NULL,
    record_count NUMBER,
    payload_checksum CHAR(64),
    committed_at TIMESTAMP WITH TIME ZONE,
    accepted_cursor_value VARCHAR2(1000),
    accepted_batch_id VARCHAR2(255),
    accepted_record_count NUMBER,
    accepted_payload_checksum CHAR(64),
    accepted_at TIMESTAMP WITH TIME ZONE,
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL,
    error_message VARCHAR2(4000),
    CONSTRAINT source_checkpoint_class_ck
        CHECK (recovery_class IN ('A', 'B', 'C')),
    CONSTRAINT source_checkpoint_status_ck
        CHECK (batch_status IN ('CAPTURED', 'LOADED', 'ACCEPTED', 'FAILED'))
);

CREATE TABLE control.release_registry (
    release_id VARCHAR2(255) PRIMARY KEY,
    product_id VARCHAR2(255) NOT NULL,
    airflow_run_id VARCHAR2(1000) NOT NULL,
    git_sha VARCHAR2(64) NOT NULL,
    code_sha256 CHAR(64) NOT NULL,
    git_dirty NUMBER(1) NOT NULL,
    source_versions_json CLOB NOT NULL,
    file_uri VARCHAR2(2000),
    file_sha256 CHAR(64),
    manifest_json CLOB,
    manifest_sha256 CHAR(64),
    status VARCHAR2(20) NOT NULL,
    failure_stage VARCHAR2(20),
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL,
    published_at TIMESTAMP WITH TIME ZONE,
    validation_json CLOB,
    error_message VARCHAR2(4000),
    CONSTRAINT release_source_versions_json_ck
        CHECK (source_versions_json IS JSON),
    CONSTRAINT release_validation_json_ck
        CHECK (validation_json IS JSON),
    CONSTRAINT release_manifest_json_ck
        CHECK (manifest_json IS JSON),
    CONSTRAINT release_git_dirty_ck
        CHECK (git_dirty IN (0, 1)),
    CONSTRAINT release_status_ck
        CHECK (status IN (
            'BUILDING', 'CREATED', 'PUBLISHING',
            'VALIDATED', 'PUBLISHED', 'FAILED'
        )),
    CONSTRAINT release_failure_stage_ck
        CHECK (failure_stage IN ('BUILD', 'RELEASE', 'PUBLISH', 'VALIDATE'))
);

CREATE TABLE control.active_reporting_release (
    product_id VARCHAR2(255) PRIMARY KEY,
    release_id VARCHAR2(255) NOT NULL,
    activated_at TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT active_release_registry_fk
        FOREIGN KEY (release_id) REFERENCES control.release_registry (release_id)
);

GRANT SELECT ON control.active_reporting_release TO reporting;

EXIT
SQL
