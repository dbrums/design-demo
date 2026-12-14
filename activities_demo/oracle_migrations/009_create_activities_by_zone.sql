WHENEVER SQLERROR EXIT SQL.SQLCODE

ALTER SESSION SET CONTAINER = FREEPDB1;

CREATE TABLE reporting.rpt_activities_by_zone (
    activity_pk VARCHAR2(32 CHAR) PRIMARY KEY,
    activity_id VARCHAR2(36 CHAR),
    zone NUMBER(38),
    activity_type VARCHAR2(8 CHAR),
    activity_subtype VARCHAR2(1 CHAR),
    testing_window VARCHAR2(6 CHAR),
    score BINARY_DOUBLE,
    activity_date DATE,
    completed_at TIMESTAMP WITH TIME ZONE,
    loaded_at TIMESTAMP WITH TIME ZONE,
    updated_at TIMESTAMP WITH TIME ZONE
);

EXIT
