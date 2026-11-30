-- CommerceLake Data Engineering Project
-- Monitoring Delta Table Definitions
-- Step 8: Ingestion Audit Logging
-- Includes corrected NULL-safe CHECK constraints.
-- Intended for initial schema deployment.
-- Existing CHECK constraints must not be added twice.

CREATE SCHEMA IF NOT EXISTS commercelake.monitoring;

-- ======================================================================
-- Table: commercelake.monitoring.pipeline_runs
-- ======================================================================

CREATE TABLE IF NOT EXISTS commercelake.monitoring.pipeline_runs (

    -- Pipeline identification
    pipeline_run_id STRING NOT NULL,
    pipeline_name STRING NOT NULL,
    execution_type STRING NOT NULL,
    environment STRING NOT NULL,
    is_test_run BOOLEAN NOT NULL,
    is_backfilled BOOLEAN NOT NULL,

    -- Execution timing
    start_timestamp TIMESTAMP NOT NULL,
    end_timestamp TIMESTAMP,
    duration_seconds DOUBLE,

    -- File processing metrics
    discovered_files BIGINT,
    planned_files BIGINT,
    processed_files BIGINT,
    successful_files BIGINT,
    planning_skipped_files BIGINT,
    runtime_skipped_files BIGINT,
    failed_files BIGINT,
    unprocessed_files BIGINT,
    uncertain_write_files BIGINT,

    -- Record processing metrics
    total_source_records BIGINT,
    total_inserted_records BIGINT,

    -- Execution status
    pipeline_status STRING NOT NULL,
    error_message STRING,

    -- Audit metadata
    created_at TIMESTAMP NOT NULL,
    updated_at TIMESTAMP NOT NULL

)
USING DELTA
COMMENT 'Persistent pipeline execution history and ingestion metrics for CommerceLake';

ALTER TABLE commercelake.monitoring.pipeline_runs
ADD CONSTRAINT valid_pipeline_status
CHECK (
pipeline_status IN (
            'RUNNING',
            'SUCCESS',
            'FAILED',
            'NO_NEW_FILES'
        )
);

ALTER TABLE commercelake.monitoring.pipeline_runs
ADD CONSTRAINT valid_execution_type
CHECK (
execution_type IN (
            'INITIAL',
            'INCREMENTAL',
            'RERUN',
            'GUARD_TEST',
            'FAILURE_TEST'
        )
);

ALTER TABLE commercelake.monitoring.pipeline_runs
ADD CONSTRAINT valid_pipeline_identifiers
CHECK (
LENGTH(TRIM(pipeline_run_id)) > 0
        AND LENGTH(TRIM(pipeline_name)) > 0
        AND LENGTH(TRIM(environment)) > 0
);

ALTER TABLE commercelake.monitoring.pipeline_runs
ADD CONSTRAINT valid_pipeline_duration
CHECK (
duration_seconds IS NULL
        OR duration_seconds >= 0
);

ALTER TABLE commercelake.monitoring.pipeline_runs
ADD CONSTRAINT valid_pipeline_timestamps
CHECK (
end_timestamp IS NULL
        OR end_timestamp >= start_timestamp
);

ALTER TABLE commercelake.monitoring.pipeline_runs
ADD CONSTRAINT valid_pipeline_file_metrics
CHECK (
(discovered_files IS NULL OR discovered_files >= 0)
AND (planned_files IS NULL OR planned_files >= 0)
AND (processed_files IS NULL OR processed_files >= 0)
AND (successful_files IS NULL OR successful_files >= 0)
AND (planning_skipped_files IS NULL OR planning_skipped_files >= 0)
AND (runtime_skipped_files IS NULL OR runtime_skipped_files >= 0)
AND (failed_files IS NULL OR failed_files >= 0)
AND (unprocessed_files IS NULL OR unprocessed_files >= 0)
AND (uncertain_write_files IS NULL OR uncertain_write_files >= 0)
);

ALTER TABLE commercelake.monitoring.pipeline_runs
ADD CONSTRAINT valid_pipeline_record_metrics
CHECK (
(total_source_records IS NULL OR total_source_records >= 0)
AND (total_inserted_records IS NULL OR total_inserted_records >= 0)
);

ALTER TABLE commercelake.monitoring.pipeline_runs
ADD CONSTRAINT valid_pipeline_audit_timestamps
CHECK (
updated_at >= created_at
);

ALTER TABLE commercelake.monitoring.pipeline_runs
ADD CONSTRAINT valid_discovery_reconciliation
CHECK (
discovered_files IS NULL
OR planned_files IS NULL
OR planning_skipped_files IS NULL
OR (
            discovered_files =
                planned_files + planning_skipped_files
            )
);

ALTER TABLE commercelake.monitoring.pipeline_runs
ADD CONSTRAINT valid_execution_reconciliation
CHECK (
planned_files IS NULL
OR processed_files IS NULL
OR unprocessed_files IS NULL
OR (
            planned_files =
                processed_files + unprocessed_files
            )
);

ALTER TABLE commercelake.monitoring.pipeline_runs
ADD CONSTRAINT valid_processing_reconciliation
CHECK (
processed_files IS NULL
OR successful_files IS NULL
OR runtime_skipped_files IS NULL
OR failed_files IS NULL
OR (
            processed_files =
                successful_files
                + runtime_skipped_files
                + failed_files
            )
);

ALTER TABLE commercelake.monitoring.pipeline_runs
ADD CONSTRAINT valid_no_new_files_outcome
CHECK (
pipeline_status <> 'NO_NEW_FILES'
        OR (
            planned_files IS NOT NULL
            AND planned_files = 0
            AND total_inserted_records IS NOT NULL
            AND total_inserted_records = 0
        )
);

ALTER TABLE commercelake.monitoring.pipeline_runs
ADD CONSTRAINT valid_successful_pipeline_outcome
CHECK (
pipeline_status <> 'SUCCESS'
        OR (
            (
                failed_files = 0
                OR (
                    is_backfilled = TRUE
                    AND failed_files IS NULL
                )
            )
            AND (
                unprocessed_files = 0
                OR (
                    is_backfilled = TRUE
                    AND unprocessed_files IS NULL
                )
            )
            AND (
                uncertain_write_files = 0
                OR (
                    is_backfilled = TRUE
                    AND uncertain_write_files IS NULL
                )
            )
        )
);

-- ======================================================================
-- Table: commercelake.monitoring.ingestion_log
-- ======================================================================

CREATE TABLE IF NOT EXISTS commercelake.monitoring.ingestion_log (

    -- Audit identification
    ingestion_log_id STRING NOT NULL,
    pipeline_run_id STRING NOT NULL,
    entity STRING NOT NULL,
    batch_id STRING NOT NULL,
    is_backfilled BOOLEAN NOT NULL,

    -- Source file information
    source_file_path STRING NOT NULL,
    file_format STRING NOT NULL,
    file_size_bytes BIGINT,
    target_table STRING NOT NULL,

    -- Execution information
    execution_sequence INT,
    attempt_number INT NOT NULL,
    start_timestamp TIMESTAMP,
    end_timestamp TIMESTAMP,
    duration_seconds DOUBLE,

    -- Ingestion metrics
    source_records BIGINT,
    inserted_records BIGINT,
    delta_version BIGINT,
    write_uncertain BOOLEAN NOT NULL,

    -- Execution outcome
    file_status STRING NOT NULL,
    skip_stage STRING,
    message STRING,

    -- Audit metadata
    created_at TIMESTAMP NOT NULL,
    updated_at TIMESTAMP NOT NULL

)
USING DELTA
COMMENT 'File-level ingestion history, processing metrics and execution outcomes for CommerceLake';

ALTER TABLE commercelake.monitoring.ingestion_log
ADD CONSTRAINT valid_file_status
CHECK (
file_status IN (
            'PENDING',
            'RUNNING',
            'SUCCESS',
            'SKIPPED',
            'FAILED'
        )
);

ALTER TABLE commercelake.monitoring.ingestion_log
ADD CONSTRAINT valid_file_format
CHECK (
file_format IN (
            'csv',
            'json',
            'parquet'
        )
);

ALTER TABLE commercelake.monitoring.ingestion_log
ADD CONSTRAINT valid_source_entity
CHECK (
entity IN (
            'customers',
            'products',
            'orders',
            'order_items',
            'payments'
        )
);

ALTER TABLE commercelake.monitoring.ingestion_log
ADD CONSTRAINT valid_ingestion_identifiers
CHECK (
LENGTH(TRIM(ingestion_log_id)) > 0
        AND LENGTH(TRIM(pipeline_run_id)) > 0
        AND LENGTH(TRIM(batch_id)) > 0
        AND LENGTH(TRIM(target_table)) > 0
);

ALTER TABLE commercelake.monitoring.ingestion_log
ADD CONSTRAINT valid_source_file_path
CHECK (
source_file_path LIKE
            '/Volumes/commercelake/landing/source_data/%'
);

ALTER TABLE commercelake.monitoring.ingestion_log
ADD CONSTRAINT valid_attempt_number
CHECK (
attempt_number >= 1
);

ALTER TABLE commercelake.monitoring.ingestion_log
ADD CONSTRAINT valid_execution_sequence
CHECK (
execution_sequence IS NULL
        OR execution_sequence >= 1
);

ALTER TABLE commercelake.monitoring.ingestion_log
ADD CONSTRAINT valid_file_size
CHECK (
file_size_bytes IS NULL
        OR file_size_bytes >= 0
);

ALTER TABLE commercelake.monitoring.ingestion_log
ADD CONSTRAINT valid_file_duration
CHECK (
duration_seconds IS NULL
        OR duration_seconds >= 0
);

ALTER TABLE commercelake.monitoring.ingestion_log
ADD CONSTRAINT valid_file_timestamps
CHECK (
end_timestamp IS NULL
        OR start_timestamp IS NULL
        OR end_timestamp >= start_timestamp
);

ALTER TABLE commercelake.monitoring.ingestion_log
ADD CONSTRAINT valid_file_record_metrics
CHECK (
(source_records IS NULL OR source_records >= 0)
AND (inserted_records IS NULL OR inserted_records >= 0)
);

ALTER TABLE commercelake.monitoring.ingestion_log
ADD CONSTRAINT valid_delta_version
CHECK (
delta_version IS NULL
        OR delta_version >= 0
);

ALTER TABLE commercelake.monitoring.ingestion_log
ADD CONSTRAINT valid_skip_stage
CHECK (
(
            file_status = 'SKIPPED'
            AND skip_stage IS NOT NULL
            AND skip_stage IN ('PLANNING', 'RUNTIME')
        )
        OR (
            file_status <> 'SKIPPED'
            AND skip_stage IS NULL
        )
);

ALTER TABLE commercelake.monitoring.ingestion_log
ADD CONSTRAINT valid_skipped_file_outcome
CHECK (
file_status <> 'SKIPPED'
        OR (
            inserted_records IS NOT NULL
            AND inserted_records = 0
            AND write_uncertain = FALSE
        )
);

ALTER TABLE commercelake.monitoring.ingestion_log
ADD CONSTRAINT valid_successful_file_outcome
CHECK (
file_status <> 'SUCCESS'
        OR (
            source_records IS NOT NULL
            AND inserted_records IS NOT NULL
            AND source_records > 0
            AND source_records = inserted_records
            AND delta_version IS NOT NULL
            AND write_uncertain = FALSE
        )
);

ALTER TABLE commercelake.monitoring.ingestion_log
ADD CONSTRAINT valid_uncertain_write_outcome
CHECK (
write_uncertain = FALSE
        OR (
            file_status = 'FAILED'
            AND inserted_records IS NULL
        )
);

ALTER TABLE commercelake.monitoring.ingestion_log
ADD CONSTRAINT valid_planning_skip_sequence
CHECK (
skip_stage IS NULL
        OR skip_stage <> 'PLANNING'
        OR execution_sequence IS NULL
);

ALTER TABLE commercelake.monitoring.ingestion_log
ADD CONSTRAINT valid_ingestion_audit_timestamps
CHECK (
updated_at >= created_at
);

-- ======================================================================
-- Table: commercelake.monitoring.error_log
-- ======================================================================

CREATE TABLE IF NOT EXISTS commercelake.monitoring.error_log (

    -- Error identification
    error_id STRING NOT NULL,
    pipeline_run_id STRING NOT NULL,
    ingestion_log_id STRING,
    is_backfilled BOOLEAN NOT NULL,

    -- Source context
    entity STRING,
    batch_id STRING,
    source_file_path STRING,
    target_table STRING,

    -- Error information
    error_timestamp TIMESTAMP NOT NULL,
    error_stage STRING NOT NULL,
    error_type STRING NOT NULL,
    error_message STRING NOT NULL,
    severity STRING NOT NULL,
    is_retryable BOOLEAN,

    -- Audit metadata
    created_at TIMESTAMP NOT NULL

)
USING DELTA
COMMENT 'Persistent error events, failure context and troubleshooting information for CommerceLake';

ALTER TABLE commercelake.monitoring.error_log
ADD CONSTRAINT valid_error_identifiers
CHECK (
LENGTH(TRIM(error_id)) > 0
        AND LENGTH(TRIM(pipeline_run_id)) > 0
);

ALTER TABLE commercelake.monitoring.error_log
ADD CONSTRAINT valid_error_ingestion_reference
CHECK (
ingestion_log_id IS NULL
        OR LENGTH(TRIM(ingestion_log_id)) > 0
);

ALTER TABLE commercelake.monitoring.error_log
ADD CONSTRAINT valid_error_severity
CHECK (
severity IN (
            'WARNING',
            'ERROR',
            'CRITICAL'
        )
);

ALTER TABLE commercelake.monitoring.error_log
ADD CONSTRAINT valid_error_stage
CHECK (
error_stage IN (
            'DISCOVERY',
            'PLANNING',
            'READING',
            'SCHEMA_VALIDATION',
            'METADATA_ENRICHMENT',
            'INGESTION_GUARD',
            'WRITING',
            'VERIFICATION',
            'AUDIT_LOGGING'
        )
);

ALTER TABLE commercelake.monitoring.error_log
ADD CONSTRAINT valid_error_type
CHECK (
LENGTH(TRIM(error_type)) > 0
);

ALTER TABLE commercelake.monitoring.error_log
ADD CONSTRAINT valid_error_message
CHECK (
LENGTH(TRIM(error_message)) > 0
);

ALTER TABLE commercelake.monitoring.error_log
ADD CONSTRAINT valid_error_entity
CHECK (
entity IS NULL
        OR entity IN (
            'customers',
            'products',
            'orders',
            'order_items',
            'payments'
        )
);

ALTER TABLE commercelake.monitoring.error_log
ADD CONSTRAINT valid_error_batch_id
CHECK (
batch_id IS NULL
        OR LENGTH(TRIM(batch_id)) > 0
);

ALTER TABLE commercelake.monitoring.error_log
ADD CONSTRAINT valid_error_source_path
CHECK (
source_file_path IS NULL
        OR LENGTH(TRIM(source_file_path)) > 0
);

ALTER TABLE commercelake.monitoring.error_log
ADD CONSTRAINT valid_error_target_table
CHECK (
target_table IS NULL
        OR LENGTH(TRIM(target_table)) > 0
);

ALTER TABLE commercelake.monitoring.error_log
ADD CONSTRAINT valid_error_audit_timestamp
CHECK (
created_at >= error_timestamp
);
