from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Any

import oracledb
from support.common.oracle import lob_value

if TYPE_CHECKING:
    from oracledb import Connection


SOURCE_TRANSITIONS = {
    "CAPTURED": {"LOADED", "FAILED"},
    "LOADED": {"ACCEPTED", "FAILED"},
    "ACCEPTED": set(),
    "FAILED": {"CAPTURED"},
}


def _validate_source_transition(current: str, target: str) -> None:
    if target not in SOURCE_TRANSITIONS.get(current, set()):
        raise ValueError(f"Invalid source checkpoint transition: {current} -> {target}")


@dataclass(frozen=True)
class SourceCheckpoint:
    source_id: str
    recovery_class: str
    cursor_value: str | None
    last_batch_id: str | None
    batch_status: str
    record_count: int | None
    payload_checksum: str | None
    committed_at: datetime | None
    accepted_cursor_value: str | None
    accepted_batch_id: str | None
    accepted_record_count: int | None
    accepted_payload_checksum: str | None
    accepted_at: datetime | None
    updated_at: datetime
    error_message: str | None


@dataclass(frozen=True)
class Release:
    release_id: str
    product_id: str
    airflow_run_id: str
    git_sha: str
    code_sha256: str
    git_dirty: bool
    source_versions: dict[str, str]
    file_uri: str | None
    file_sha256: str | None
    manifest: dict[str, Any] | None
    manifest_sha256: str | None
    status: str
    failure_stage: str | None
    validation: dict[str, Any] | None


class SourceCheckpointRepository:
    def __init__(self, connection: Connection) -> None:
        self.connection = connection

    def get(
        self, source_id: str, *, for_update: bool = False
    ) -> SourceCheckpoint | None:
        suffix = " FOR UPDATE" if for_update else ""
        cursor = self.connection.cursor()
        cursor.execute(
            """
            SELECT source_id, recovery_class, cursor_value, last_batch_id,
                   batch_status, record_count, payload_checksum, committed_at,
                   accepted_cursor_value, accepted_batch_id,
                   accepted_record_count, accepted_payload_checksum, accepted_at,
                   updated_at, error_message
              FROM source_checkpoint
             WHERE source_id = :source_id
            """
            + suffix,
            source_id=source_id,
        )
        row = cursor.fetchone()
        if row is None:
            return None
        return SourceCheckpoint(*[lob_value(value) for value in row])

    def record_capture(
        self,
        *,
        source_id: str,
        cursor_value: str,
        batch_id: str,
        record_count: int,
        payload_checksum: str,
    ) -> SourceCheckpoint:
        current = self.get(source_id, for_update=True)
        if (
            current
            and current.last_batch_id == batch_id
            and current.batch_status
            in {
                "CAPTURED",
                "LOADED",
                "ACCEPTED",
            }
        ):
            self.connection.commit()
            return current
        if current and current.batch_status in {"CAPTURED", "LOADED"}:
            self.connection.rollback()
            raise RuntimeError(
                f"Source {source_id} still has in-flight batch "
                f"{current.last_batch_id} ({current.batch_status})"
            )

        cursor = self.connection.cursor()
        values = {
            "source_id": source_id,
            "cursor_value": cursor_value,
            "batch_id": batch_id,
            "record_count": record_count,
            "payload_checksum": payload_checksum,
        }
        if current is None:
            cursor.execute(
                """
                INSERT INTO source_checkpoint (
                    source_id, recovery_class, cursor_value, last_batch_id,
                    batch_status, record_count, payload_checksum, committed_at,
                    accepted_cursor_value, accepted_batch_id,
                    accepted_record_count, accepted_payload_checksum, accepted_at,
                    updated_at, error_message
                ) VALUES (
                    :source_id, 'C', :cursor_value, :batch_id, 'CAPTURED',
                    :record_count, :payload_checksum, SYSTIMESTAMP,
                    NULL, NULL, NULL, NULL, NULL,
                    SYSTIMESTAMP, NULL
                )
                """,
                values,
            )
        else:
            cursor.execute(
                """
                UPDATE source_checkpoint
                   SET recovery_class = 'C',
                       cursor_value = :cursor_value,
                       last_batch_id = :batch_id,
                       batch_status = 'CAPTURED',
                       record_count = :record_count,
                       payload_checksum = :payload_checksum,
                       committed_at = SYSTIMESTAMP,
                       updated_at = SYSTIMESTAMP,
                       error_message = NULL
                 WHERE source_id = :source_id
                """,
                values,
            )
        self.connection.commit()
        checkpoint = self.get(source_id)
        assert checkpoint is not None
        return checkpoint

    def transition(
        self,
        source_id: str,
        batch_id: str,
        current_status: str,
        target_status: str,
    ) -> SourceCheckpoint:
        _validate_source_transition(current_status, target_status)
        cursor = self.connection.cursor()
        cursor.execute(
            """
            UPDATE source_checkpoint
               SET batch_status = :target_status,
                   accepted_cursor_value = CASE
                       WHEN :target_status = 'ACCEPTED' THEN cursor_value
                       ELSE accepted_cursor_value
                   END,
                   accepted_batch_id = CASE
                       WHEN :target_status = 'ACCEPTED' THEN last_batch_id
                       ELSE accepted_batch_id
                   END,
                   accepted_record_count = CASE
                       WHEN :target_status = 'ACCEPTED' THEN record_count
                       ELSE accepted_record_count
                   END,
                   accepted_payload_checksum = CASE
                       WHEN :target_status = 'ACCEPTED' THEN payload_checksum
                       ELSE accepted_payload_checksum
                   END,
                   accepted_at = CASE
                       WHEN :target_status = 'ACCEPTED' THEN SYSTIMESTAMP
                       ELSE accepted_at
                   END,
                   updated_at = SYSTIMESTAMP,
                   error_message = NULL
             WHERE source_id = :source_id
               AND last_batch_id = :batch_id
               AND batch_status = :current_status
            """,
            target_status=target_status,
            source_id=source_id,
            batch_id=batch_id,
            current_status=current_status,
        )
        if cursor.rowcount != 1:
            self.connection.rollback()
            checkpoint = self.get(source_id)
            if (
                checkpoint
                and checkpoint.last_batch_id == batch_id
                and _source_status_at_or_after(checkpoint.batch_status, target_status)
            ):
                return checkpoint
            raise RuntimeError(
                f"Checkpoint compare-and-set failed for {source_id}/{batch_id}: "
                f"expected {current_status}"
            )
        self.connection.commit()
        checkpoint = self.get(source_id)
        assert checkpoint is not None
        return checkpoint

    def fail(
        self,
        source_id: str,
        batch_id: str,
        message: str,
        *,
        expected_status: str,
    ) -> None:
        if expected_status == "ACCEPTED":
            return
        cursor = self.connection.cursor()
        cursor.execute(
            """
            UPDATE source_checkpoint
               SET batch_status = 'FAILED',
                   updated_at = SYSTIMESTAMP,
                   error_message = :message
             WHERE source_id = :source_id
               AND last_batch_id = :batch_id
               AND batch_status = :expected_status
            """,
            message=message[:4000],
            source_id=source_id,
            batch_id=batch_id,
            expected_status=expected_status,
        )
        if cursor.rowcount != 1:
            self.connection.rollback()
            checkpoint = self.get(source_id)
            if (
                checkpoint is not None
                and checkpoint.last_batch_id == batch_id
                and (
                    checkpoint.batch_status == "FAILED"
                    or _source_status_at_or_after(
                        checkpoint.batch_status, expected_status
                    )
                )
            ):
                return
            raise RuntimeError(
                f"Checkpoint failure compare-and-set failed for "
                f"{source_id}/{batch_id}: expected {expected_status}"
            )
        self.connection.commit()


def _source_status_at_or_after(current: str, target: str) -> bool:
    order = {"CAPTURED": 0, "LOADED": 1, "ACCEPTED": 2}
    return current in order and target in order and order[current] >= order[target]


RELEASE_TRANSITIONS = {
    "BUILDING": {"CREATED", "FAILED"},
    "CREATED": {"BUILDING", "PUBLISHING", "FAILED"},
    "PUBLISHING": {"VALIDATED", "FAILED"},
    "VALIDATED": {"PUBLISHED", "FAILED"},
    "PUBLISHED": set(),
    "FAILED": {"BUILDING", "PUBLISHING"},
}


class ReleaseRepository:
    def __init__(self, connection: Connection) -> None:
        self.connection = connection

    def get(self, release_id: str, *, for_update: bool = False) -> Release | None:
        suffix = " FOR UPDATE" if for_update else ""
        cursor = self.connection.cursor()
        cursor.execute(
            """
            SELECT release_id, product_id, airflow_run_id, git_sha,
                   code_sha256, git_dirty, source_versions_json,
                   file_uri, file_sha256, manifest_json, manifest_sha256, status,
                   failure_stage, validation_json
              FROM release_registry
             WHERE release_id = :release_id
            """
            + suffix,
            release_id=release_id,
        )
        row = cursor.fetchone()
        if row is None:
            return None
        values = [lob_value(value) for value in row]
        values[5] = bool(values[5])
        values[6] = _decode_json(values[6])
        values[9] = _decode_json(values[9]) if values[9] else None
        values[13] = _decode_json(values[13]) if values[13] else None
        return Release(*values)

    def create(
        self,
        *,
        release_id: str,
        product_id: str,
        airflow_run_id: str,
        git_sha: str,
        code_sha256: str,
        git_dirty: bool,
        source_versions: dict[str, str],
    ) -> Release:
        existing = self.get(release_id, for_update=True)
        if existing:
            if (
                existing.product_id != product_id
                or existing.airflow_run_id != airflow_run_id
                or existing.git_sha != git_sha
                or existing.code_sha256 != code_sha256
                or existing.git_dirty != git_dirty
                or existing.source_versions != source_versions
            ):
                self.connection.rollback()
                raise RuntimeError(f"Release ID collision: {release_id}")
            self.connection.commit()
            return existing
        cursor = self.connection.cursor()
        cursor.execute(
            """
            INSERT INTO release_registry (
                release_id, product_id, airflow_run_id, git_sha,
                code_sha256, git_dirty, source_versions_json,
                status, created_at, updated_at
            ) VALUES (
                :release_id, :product_id, :airflow_run_id, :git_sha,
                :code_sha256, :git_dirty, :source_versions_json,
                'BUILDING', SYSTIMESTAMP, SYSTIMESTAMP
            )
            """,
            release_id=release_id,
            product_id=product_id,
            airflow_run_id=airflow_run_id,
            git_sha=git_sha,
            code_sha256=code_sha256,
            git_dirty=1 if git_dirty else 0,
            source_versions_json=json.dumps(source_versions, sort_keys=True),
        )
        self.connection.commit()
        release = self.get(release_id)
        assert release is not None
        return release

    def transition(
        self,
        release_id: str,
        current_status: str,
        target_status: str,
        *,
        file_uri: str | None = None,
        file_sha256: str | None = None,
        manifest: dict[str, Any] | None = None,
        manifest_sha256: str | None = None,
        validation: dict[str, Any] | None = None,
    ) -> Release:
        if target_status not in RELEASE_TRANSITIONS.get(current_status, set()):
            raise ValueError(
                f"Invalid release transition: {current_status} -> {target_status}"
            )
        cursor = self.connection.cursor()
        cursor.setinputsizes(
            manifest_json=oracledb.DB_TYPE_CLOB,
            validation_json=oracledb.DB_TYPE_CLOB,
        )
        cursor.execute(
            """
            UPDATE release_registry
               SET status = :target_status,
                   file_uri = COALESCE(:file_uri, file_uri),
                   file_sha256 = COALESCE(:file_sha256, file_sha256),
                   manifest_json = COALESCE(:manifest_json, manifest_json),
                   manifest_sha256 = COALESCE(:manifest_sha256, manifest_sha256),
                   validation_json = COALESCE(:validation_json, validation_json),
                   failure_stage = NULL,
                   error_message = NULL,
                   updated_at = SYSTIMESTAMP
             WHERE release_id = :release_id
               AND status = :current_status
            """,
            target_status=target_status,
            file_uri=file_uri,
            file_sha256=file_sha256,
            manifest_json=(
                json.dumps(manifest, indent=2, sort_keys=True) + "\n"
                if manifest is not None
                else None
            ),
            manifest_sha256=manifest_sha256,
            validation_json=(
                json.dumps(validation, sort_keys=True)
                if validation is not None
                else None
            ),
            release_id=release_id,
            current_status=current_status,
        )
        if cursor.rowcount != 1:
            self.connection.rollback()
            raise RuntimeError(
                f"Release compare-and-set failed for {release_id}: "
                f"expected {current_status}"
            )
        self.connection.commit()
        release = self.get(release_id)
        assert release is not None
        return release

    def fail(
        self,
        release_id: str,
        stage: str,
        message: str,
        *,
        expected_status: str,
    ) -> None:
        cursor = self.connection.cursor()
        cursor.execute(
            """
            UPDATE release_registry
               SET status = 'FAILED', failure_stage = :stage,
                   error_message = :message, updated_at = SYSTIMESTAMP
             WHERE release_id = :release_id
               AND status = :expected_status
            """,
            stage=stage,
            message=message[:4000],
            release_id=release_id,
            expected_status=expected_status,
        )
        if cursor.rowcount != 1:
            self.connection.rollback()
            release = self.get(release_id)
            if release is not None and (
                release.status == "FAILED"
                or _release_status_at_or_after(release.status, expected_status)
            ):
                return
            raise RuntimeError(
                f"Release failure compare-and-set failed for {release_id}: "
                f"expected {expected_status}"
            )
        self.connection.commit()

    def activate(self, release_id: str) -> Release:
        release = self.get(release_id, for_update=True)
        if release is None:
            self.connection.rollback()
            raise RuntimeError(f"Unknown release: {release_id}")
        if release.status == "PUBLISHED":
            self.connection.commit()
            return release
        if release.status != "VALIDATED":
            self.connection.rollback()
            raise RuntimeError(
                f"Release {release_id} must be VALIDATED, found {release.status}"
            )

        cursor = self.connection.cursor()
        cursor.execute(
            """
            MERGE INTO active_reporting_release target
            USING (
                SELECT :product_id product_id, :release_id release_id FROM dual
            ) incoming
               ON (target.product_id = incoming.product_id)
            WHEN MATCHED THEN UPDATE SET
                target.release_id = incoming.release_id,
                target.activated_at = SYSTIMESTAMP
            WHEN NOT MATCHED THEN INSERT (
                product_id, release_id, activated_at
            ) VALUES (
                incoming.product_id, incoming.release_id, SYSTIMESTAMP
            )
            """,
            product_id=release.product_id,
            release_id=release_id,
        )
        cursor.execute(
            """
            UPDATE release_registry
               SET status = 'PUBLISHED', published_at = SYSTIMESTAMP,
                   updated_at = SYSTIMESTAMP
             WHERE release_id = :release_id AND status = 'VALIDATED'
            """,
            release_id=release_id,
        )
        if cursor.rowcount != 1:
            self.connection.rollback()
            raise RuntimeError(f"Activation compare-and-set failed for {release_id}")
        self.connection.commit()
        published = self.get(release_id)
        assert published is not None
        return published

    def reactivate(self, release_id: str) -> Release:
        """Point a product back to a previously published release."""
        release = self.get(release_id, for_update=True)
        if release is None:
            self.connection.rollback()
            raise RuntimeError(f"Unknown release: {release_id}")
        if release.status != "PUBLISHED":
            self.connection.rollback()
            raise RuntimeError(
                f"Rollback target {release_id} must be PUBLISHED, "
                f"found {release.status}"
            )
        cursor = self.connection.cursor()
        cursor.execute(
            """
            MERGE INTO active_reporting_release target
            USING (
                SELECT :product_id product_id, :release_id release_id FROM dual
            ) incoming
               ON (target.product_id = incoming.product_id)
            WHEN MATCHED THEN UPDATE SET
                target.release_id = incoming.release_id,
                target.activated_at = SYSTIMESTAMP
            WHEN NOT MATCHED THEN INSERT (
                product_id, release_id, activated_at
            ) VALUES (
                incoming.product_id, incoming.release_id, SYSTIMESTAMP
            )
            """,
            product_id=release.product_id,
            release_id=release_id,
        )
        self.connection.commit()
        return release


def _decode_json(value: Any) -> Any:
    return json.loads(value) if isinstance(value, str | bytes | bytearray) else value


def _release_status_at_or_after(current: str, expected: str) -> bool:
    order = {
        "BUILDING": 0,
        "CREATED": 1,
        "PUBLISHING": 2,
        "VALIDATED": 3,
        "PUBLISHED": 4,
    }
    return current in order and expected in order and order[current] >= order[expected]
