WHENEVER SQLERROR EXIT SQL.SQLCODE

ALTER SESSION SET CONTAINER = FREEPDB1;

DECLARE
    column_count PLS_INTEGER;
BEGIN
    SELECT count(*)
      INTO column_count
      FROM dba_tab_columns
     WHERE owner = 'REPORTING'
       AND table_name = 'CATEGORY'
       AND column_name = 'LOAD_DATE';

    IF column_count = 0 THEN
        EXECUTE IMMEDIATE 'ALTER TABLE reporting.category ADD load_date DATE';
    END IF;

    SELECT count(*)
      INTO column_count
      FROM dba_tab_columns
     WHERE owner = 'REPORTING'
       AND table_name = 'CATEGORY'
       AND column_name = 'LOAD_ID';

    IF column_count = 0 THEN
        EXECUTE IMMEDIATE 'ALTER TABLE reporting.category ADD load_id CLOB';
    END IF;
END;
/

EXIT
