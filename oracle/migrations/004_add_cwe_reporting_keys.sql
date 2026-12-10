WHENEVER SQLERROR EXIT SQL.SQLCODE

-- Apply after 003 with publication paused. The next replace run supplies the keys.
ALTER SESSION SET CONTAINER = FREEPDB1;

ALTER TABLE reporting.rpt_category ADD (category_pk VARCHAR2(32 CHAR));
ALTER TABLE reporting.rpt_classification_view ADD (view_pk VARCHAR2(32 CHAR));
ALTER TABLE reporting.rpt_version_summary ADD (version_pk VARCHAR2(32 CHAR));
ALTER TABLE reporting.rpt_weakness ADD (weakness_pk VARCHAR2(32 CHAR));
ALTER TABLE reporting.rpt_weakness_by_abstraction ADD (abstraction_pk VARCHAR2(32 CHAR));

EXIT
