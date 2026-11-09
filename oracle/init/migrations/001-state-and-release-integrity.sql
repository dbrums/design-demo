WHENEVER SQLERROR EXIT SQL.SQLCODE
ALTER SESSION SET CONTAINER = FREEPDB1;

DECLARE
    PROCEDURE add_column_if_missing(
        owner_name VARCHAR2,
        table_name_value VARCHAR2,
        column_name_value VARCHAR2,
        definition VARCHAR2
    ) IS
        column_count NUMBER;
    BEGIN
        SELECT count(*)
          INTO column_count
          FROM all_tab_columns
         WHERE owner = upper(owner_name)
           AND table_name = upper(table_name_value)
           AND column_name = upper(column_name_value);
        IF column_count = 0 THEN
            EXECUTE IMMEDIATE
                'ALTER TABLE ' || owner_name || '.' || table_name_value ||
                ' ADD (' || column_name_value || ' ' || definition || ')';
        END IF;
    END;

    PROCEDURE drop_column_if_present(
        owner_name VARCHAR2,
        table_name_value VARCHAR2,
        column_name_value VARCHAR2
    ) IS
        column_count NUMBER;
    BEGIN
        SELECT count(*)
          INTO column_count
          FROM all_tab_columns
         WHERE owner = upper(owner_name)
           AND table_name = upper(table_name_value)
           AND column_name = upper(column_name_value);
        IF column_count = 1 THEN
            EXECUTE IMMEDIATE
                'ALTER TABLE ' || owner_name || '.' || table_name_value ||
                ' DROP COLUMN ' || column_name_value;
        END IF;
    END;

    PROCEDURE rename_column_if_needed(
        owner_name VARCHAR2,
        table_name_value VARCHAR2,
        old_column_name VARCHAR2,
        new_column_name VARCHAR2
    ) IS
        old_column_count NUMBER;
        new_column_count NUMBER;
    BEGIN
        SELECT count(*)
          INTO old_column_count
          FROM all_tab_columns
         WHERE owner = upper(owner_name)
           AND table_name = upper(table_name_value)
           AND column_name = upper(old_column_name);
        SELECT count(*)
          INTO new_column_count
          FROM all_tab_columns
         WHERE owner = upper(owner_name)
           AND table_name = upper(table_name_value)
           AND column_name = upper(new_column_name);
        IF old_column_count = 1 AND new_column_count = 0 THEN
            EXECUTE IMMEDIATE
                'ALTER TABLE ' || owner_name || '.' || table_name_value ||
                ' RENAME COLUMN ' || old_column_name || ' TO ' || new_column_name;
        END IF;
    END;

    PROCEDURE drop_table_if_present(
        owner_name VARCHAR2,
        table_name_value VARCHAR2
    ) IS
        table_count NUMBER;
    BEGIN
        SELECT count(*)
          INTO table_count
          FROM all_tables
         WHERE owner = upper(owner_name)
           AND table_name = upper(table_name_value);
        IF table_count = 1 THEN
            EXECUTE IMMEDIATE
                'DROP TABLE ' || owner_name || '.' || table_name_value || ' PURGE';
        END IF;
    END;

BEGIN
    add_column_if_missing('control', 'source_checkpoint',
        'accepted_cursor_value', 'VARCHAR2(1000)');
    add_column_if_missing('control', 'source_checkpoint',
        'accepted_batch_id', 'VARCHAR2(255)');
    add_column_if_missing('control', 'source_checkpoint',
        'accepted_record_count', 'NUMBER');
    add_column_if_missing('control', 'source_checkpoint',
        'accepted_payload_checksum', 'CHAR(64)');
    add_column_if_missing('control', 'source_checkpoint',
        'accepted_at', 'TIMESTAMP WITH TIME ZONE');

    add_column_if_missing('control', 'release_registry',
        'code_sha256', 'CHAR(64)');
    add_column_if_missing('control', 'release_registry',
        'git_dirty', 'NUMBER(1)');
    add_column_if_missing('control', 'release_registry',
        'manifest_json', 'CLOB');
    add_column_if_missing('control', 'release_registry',
        'manifest_sha256', 'CHAR(64)');

    rename_column_if_needed('landing', 'source_batch_file',
        'table_name', 'artifact_role');
    drop_column_if_present('landing', 'source_batch_file', 'record_count');
    drop_table_if_present('landing', 'raw_record');

    drop_column_if_present('reporting', 'weakness_version', 'source_batch_id');
    drop_column_if_present('reporting', 'category_version', 'source_batch_id');
    drop_column_if_present('reporting', 'classification_view_version', 'source_batch_id');
    drop_column_if_present('reporting', 'version_summary_version', 'source_batch_id');
END;
/

UPDATE control.source_checkpoint
   SET accepted_cursor_value = cursor_value,
       accepted_batch_id = last_batch_id,
       accepted_record_count = record_count,
       accepted_payload_checksum = payload_checksum,
       accepted_at = committed_at
 WHERE batch_status = 'ACCEPTED'
   AND accepted_batch_id IS NULL;

UPDATE control.release_registry
   SET code_sha256 = standard_hash(git_sha, 'SHA256')
 WHERE code_sha256 IS NULL;

UPDATE control.release_registry
   SET git_dirty = 0
 WHERE git_dirty IS NULL;

DECLARE
    nullable_value VARCHAR2(1);
BEGIN
    SELECT nullable
      INTO nullable_value
      FROM all_tab_columns
     WHERE owner = 'CONTROL'
       AND table_name = 'RELEASE_REGISTRY'
       AND column_name = 'CODE_SHA256';
    IF nullable_value = 'Y' THEN
        EXECUTE IMMEDIATE
            'ALTER TABLE control.release_registry MODIFY code_sha256 NOT NULL';
    END IF;

    SELECT nullable
      INTO nullable_value
      FROM all_tab_columns
     WHERE owner = 'CONTROL'
       AND table_name = 'RELEASE_REGISTRY'
       AND column_name = 'GIT_DIRTY';
    IF nullable_value = 'Y' THEN
        EXECUTE IMMEDIATE
            'ALTER TABLE control.release_registry MODIFY git_dirty NOT NULL';
    END IF;
END;
/

BEGIN
    FOR relation IN (
        SELECT view_name
          FROM all_views
         WHERE owner = 'REPORTING'
           AND view_name IN (
               'WEAKNESS', 'CATEGORY', 'CLASSIFICATION_VIEW', 'VERSION_SUMMARY'
           )
    ) LOOP
        EXECUTE IMMEDIATE
            'COMMENT ON VIEW reporting.' || relation.view_name ||
            ' IS ''reporting_product:cwe_reporting''';
    END LOOP;
END;
/

COMMIT;
