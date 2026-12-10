WHENEVER SQLERROR EXIT SQL.SQLCODE

-- Apply to an existing schema after 001 and 002, with publication paused.
ALTER SESSION SET CONTAINER = FREEPDB1;

ALTER TABLE reporting.category RENAME TO rpt_category;
ALTER TABLE reporting.classification_view RENAME TO rpt_classification_view;
ALTER TABLE reporting.version_summary RENAME TO rpt_version_summary;
ALTER TABLE reporting.weakness RENAME TO rpt_weakness;
ALTER TABLE reporting.weakness_by_abstraction RENAME TO rpt_weakness_by_abstraction;

EXIT
