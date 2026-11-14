WHENEVER SQLERROR EXIT SQL.SQLCODE

ALTER SESSION SET CONTAINER = FREEPDB1;
ALTER SESSION SET CURRENT_SCHEMA = reporting;

CREATE TABLE category (
    id CLOB,
    name CLOB,
    status CLOB,
    summary CLOB,
    load_date DATE,
    load_id CLOB
);

CREATE TABLE classification_view (
    id CLOB,
    name CLOB,
    type CLOB,
    status CLOB,
    objective CLOB
);

CREATE TABLE version_summary (
    content_version CLOB,
    content_date DATE,
    total_weaknesses NUMBER(38),
    total_categories NUMBER(38),
    total_views NUMBER(38)
);

CREATE TABLE weakness (
    id CLOB,
    name CLOB,
    abstraction CLOB,
    structure CLOB,
    status CLOB,
    description CLOB,
    likelihood_of_exploit CLOB
);

CREATE TABLE weakness_by_abstraction (
    abstraction CLOB,
    weakness_count NUMBER(38)
);

EXIT
