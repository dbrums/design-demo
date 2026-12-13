WHENEVER SQLERROR EXIT SQL.SQLCODE

ALTER SESSION SET CONTAINER = FREEPDB1;

CREATE TABLE reporting.rpt_activities_anomaly AS
    SELECT * FROM reporting.rpt_activities_by_zone WHERE 1 = 0;
ALTER TABLE reporting.rpt_activities_anomaly ADD PRIMARY KEY (activity_pk);

CREATE TABLE reporting.rpt_activity_score_anomaly AS
    SELECT * FROM reporting.rpt_activity_score_summary WHERE 1 = 0;
ALTER TABLE reporting.rpt_activity_score_anomaly ADD PRIMARY KEY (activity_score_summary_pk);

EXIT
