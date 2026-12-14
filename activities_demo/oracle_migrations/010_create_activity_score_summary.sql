WHENEVER SQLERROR EXIT SQL.SQLCODE

ALTER SESSION SET CONTAINER = FREEPDB1;

CREATE TABLE reporting.rpt_activity_score_summary (
    activity_score_summary_pk VARCHAR2(32 CHAR) PRIMARY KEY,
    activity_date DATE,
    zone NUMBER(38),
    testing_window VARCHAR2(6 CHAR),
    activity_count NUMBER(38),
    average_score BINARY_DOUBLE
);

EXIT
