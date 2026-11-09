WHENEVER SQLERROR EXIT SQL.SQLCODE
ALTER SESSION SET CONTAINER = FREEPDB1;

DECLARE
    table_count NUMBER;
BEGIN
    SELECT COUNT(*) INTO table_count
      FROM all_tables
     WHERE owner = 'LANDING' AND table_name = 'DUCKDB_BACKUP';

    IF table_count = 0 THEN
        EXECUTE IMMEDIATE '
            CREATE TABLE landing.duckdb_backup (
                source_id VARCHAR2(255) NOT NULL,
                backup_id VARCHAR2(1000) NOT NULL,
                content BLOB NOT NULL,
                size_bytes NUMBER NOT NULL,
                sha256 CHAR(64) NOT NULL,
                created_at TIMESTAMP WITH TIME ZONE NOT NULL,
                CONSTRAINT duckdb_backup_pk PRIMARY KEY (source_id, backup_id)
            )';
        EXECUTE IMMEDIATE '
            CREATE INDEX landing.duckdb_backup_created_ix
            ON landing.duckdb_backup (source_id, created_at)';
    END IF;
END;
/

BEGIN
    FOR legacy_view IN (
        SELECT view_name
          FROM all_views
         WHERE owner = 'REPORTING'
           AND view_name IN (
               'WEAKNESS', 'CATEGORY',
               'CLASSIFICATION_VIEW', 'VERSION_SUMMARY'
           )
    ) LOOP
        EXECUTE IMMEDIATE 'DROP VIEW reporting.' || legacy_view.view_name;
    END LOOP;
END;
/

EXIT
