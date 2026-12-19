#!/usr/bin/env bash
#
# s3_backup_bulkdump_bulkload.sh
#
# This source file is part of the FoundationDB open source project
#
# Copyright 2013-2026 Apple Inc. and the FoundationDB project authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# Test BulkLoad restore validation against traditional restore.
#
# This test validates BulkLoad produces identical results to traditional restore
# by comparing two restore methods using audit_storage validate_restore:
#
# 1. Loads test data into the database
# 2. Creates backup using "both" mode (writes BOTH range files AND SST files)
#    - Range files are used by traditional restore
#    - SST files are used by BulkLoad restore
# 3. Restores with --add-prefix to system keyspace using TRADITIONAL (rangefile) mode
#    - This creates a "known good" baseline in system keys
# 4. Clears normalKeys (original data)
# 5. Restores to normalKeys using BULKLOAD mode (reads SST files)
#    NOTE: If encryption is enabled, uses rangefile mode instead (BulkLoad doesn't support encryption)
# 6. Runs audit_storage validate_restore to compare (skipped if encryption enabled):
#    - BulkLoad-restored data (in normalKeys)
#    - Traditional-restored data (in system key prefix)
#    - This validates BulkLoad produces identical results to traditional restore
# 7. Cleans up validation prefix data
# 8. Tests encryption mismatch handling
#
# Usage:
#   s3_backup_bulkdump_bulkload.sh <source_dir> <build_dir> [scratch_dir] [--encrypt]

# Install signal traps. Depends on globals being set.
# Calls the cleanup function.
trap "exit 1" HUP INT PIPE QUIT TERM
trap cleanup  EXIT

# Cleanup. Called from signal trap.
function cleanup {
  # Check if test data should be preserved (common function from tests_common.sh)
  if cleanup_with_preserve_check; then
    return 0
  fi

  if type shutdown_fdb_cluster &> /dev/null; then
    shutdown_fdb_cluster
  fi

  # Best-effort removal of this run's remote objects, so failed runs against a real bucket
  # do not accumulate orphaned per-run key prefix trees.  Must happen after the cluster and
  # backup agents have stopped (no more writers) but while the blob store (MockS3 or real)
  # is still reachable.
  if [[ -n "${REMOTE_CLEANUP_URL:-}" ]] && [[ -n "${TEST_SCRATCH_DIR:-}" ]]; then
    s3_cleanup_url "${build_dir}" "${TEST_SCRATCH_DIR}" "${REMOTE_CLEANUP_URL}" "${blob_credentials_file}" || true
  fi

  if type shutdown_mocks3 &> /dev/null; then
    shutdown_mocks3
  fi
  if type shutdown_aws &> /dev/null; then
    shutdown_aws "${TEST_SCRATCH_DIR}"
  fi
  
  # Clean up encryption key file
  if [[ -n "${ENCRYPTION_KEY_FILE:-}" ]] && [[ -f "${ENCRYPTION_KEY_FILE}" ]]; then
    rm -f "${ENCRYPTION_KEY_FILE}"
  fi
}

# Resolve passed in reference to an absolute path.
# e.g. /tmp on mac is actually /private/tmp.
# $1 path to resolve
function resolve_to_absolute_path {
  local p="${1}"
  while [[ -h "${p}" ]]; do
    dir=$( cd -P "$( dirname "${p}" )" >/dev/null 2>&1 && pwd )
    p=$(readlink "${p}")
    [[ ${p} != /* ]] && p="${dir}/${p}"
  done
  realpath "${p}"
}

# Constants for validation prefix
readonly VALIDATION_PREFIX='\xff\x02/rlog/'
readonly VALIDATION_PREFIX_END='\xff\x02/rlog0'

# Restore with prefix for validation - does NOT run audit or cleanup
# Use this when you want to keep the prefixed data for later comparison
# $1 build directory, $2 scratch directory, $3 backup url, $4 tag
# $5 encryption key file (optional), $6 restore mode (optional), $7 blob credentials file (optional)
function restore_with_prefix_for_validation {
  local local_build_dir="${1}"
  local local_scratch_dir="${2}"
  local local_url="${3}"
  local local_tag="${4}"
  local local_encryption_key_file="${5:-}"
  local restore_mode="${6:-}"
  local blob_credentials="${7:-}"
  
  local fdbcli="${local_build_dir}/bin/fdbcli"
  local cluster_file="${local_scratch_dir}/loopback_cluster/fdb.cluster"
  
  log "Restoring backup with prefix ${VALIDATION_PREFIX} for validation..."
  local cmd_args=(
    "-t" "${local_tag}_validate"
    "-r" "${local_url}"
    "--add-prefix" "${VALIDATION_PREFIX}"
  )
  add_base_args cmd_args "${cluster_file}" "${local_scratch_dir}"
  add_common_optional_args cmd_args "${blob_credentials}" "${restore_mode}" "${local_encryption_key_file}"

  if ! "${local_build_dir}"/bin/fdbrestore start "${cmd_args[@]}"; then
    err "Failed to start validation restore"
    return 1
  fi

  if ! run_restore_wait "${local_build_dir}" "${local_scratch_dir}" "${local_tag}_validate"; then
    err "Validation restore failed to complete"
    return 1
  fi
  
  # Debug: Check if data was restored to the prefix
  log "Checking restored data at prefix..."
  local restored_check
  restored_check=$("${fdbcli}" -C "${cluster_file}" --exec "option on READ_SYSTEM_KEYS; getrangekeys \"${VALIDATION_PREFIX}\" \"${VALIDATION_PREFIX_END}\" 10" 2>&1) || true
  log "Restored data check: ${restored_check}"
  
  log "Validation restore with prefix completed (data kept for comparison)"
  return 0
}

# Run audit_storage validate_restore to compare normalKeys vs prefixed data
# Call this AFTER restoring with prefix and AFTER populating normalKeys with data to compare
# $1 build directory, $2 scratch directory
function run_validate_restore_audit {
  local local_build_dir="${1}"
  local local_scratch_dir="${2}"
  
  local fdbcli="${local_build_dir}/bin/fdbcli"
  local cluster_file="${local_scratch_dir}/loopback_cluster/fdb.cluster"
  
  log "Running audit_storage validate_restore..."
  
  local audit_output
  local audit_id
  local max_retries=10
  local retry_delay=5
  local attempt=0
  
  while [[ $attempt -lt $max_retries ]]; do
    attempt=$((attempt + 1))
    log "Audit attempt ${attempt}/${max_retries}..."
    
    audit_output=$("${fdbcli}" -C "${cluster_file}" --exec "audit_storage validate_restore \"\" \\xff" 2>&1)
    log "Audit command output: ${audit_output}"
    
    audit_id=$(echo "${audit_output}" | grep -oE '[0-9a-f]{32}' | head -1)
    
    if [[ -n "${audit_id}" ]]; then
      log "Audit started with ID: ${audit_id}"
      break
    fi
    
    if output_matches_E "${audit_output}" "1221|1230|1010"; then
      log "Transient error detected, retrying in ${retry_delay}s..."
      sleep $retry_delay
      continue
    fi
    
    err "Failed to extract audit ID from output: ${audit_output}"
    return 1
  done
  
  if [[ -z "${audit_id}" ]]; then
    err "Failed to start audit after ${max_retries} attempts"
    return 1
  fi

  # Monitor audit progress
  local timeout=300
  local poll_interval=5
  local elapsed=0
  
  log "Waiting for audit to complete (${timeout}s timeout)..."
  
  while [[ $elapsed -lt $timeout ]]; do
    sleep $poll_interval
    elapsed=$((elapsed + poll_interval))
    
    local status_output
    status_output=$("${fdbcli}" -C "${cluster_file}" --exec "get_audit_status validate_restore id ${audit_id}" 2>&1)
    
    if output_matches "${status_output}" "Phase.*2"; then
      log "Audit completed successfully after ${elapsed}s"
      return 0
    fi
    
    if output_matches "${status_output}" "Phase.*[34]"; then
      err "Audit failed with status: ${status_output}"
      return 1
    fi
    
    if [[ $((elapsed % 30)) -eq 0 ]]; then
      log "Still waiting for audit (${elapsed}s)... Status: ${status_output}"
    fi
  done
  
  err "Timeout waiting for audit after ${timeout}s"
  return 1
}

# Clean up the validation prefix data from system keyspace
# $1 build directory, $2 scratch directory
function cleanup_validation_prefix {
  local local_build_dir="${1}"
  local local_scratch_dir="${2}"
  
  local fdbcli="${local_build_dir}/bin/fdbcli"
  local cluster_file="${local_scratch_dir}/loopback_cluster/fdb.cluster"
  
  log "Cleaning up validation data from ${VALIDATION_PREFIX}..."
  "${fdbcli}" -C "${cluster_file}" --exec "writemode on; clearrange \"${VALIDATION_PREFIX}\" \"${VALIDATION_PREFIX_END}\"" 2>/dev/null || true
  log "Validation prefix data cleaned up"
}

# Abort a BulkLoad restore while its job is running. The restore's tasks are cancelled, so the abort has to
# cancel the job itself or the job and its exclusive range lock outlive the restore and block writes.
# A job that never existed would pass vacuously, so a cancelled job in the history is required as proof one did.
# $1 build directory, $2 scratch directory, $3 backup url, $4 tag, $5 blob credentials file
function test_bulkload_restore_abort {
  local local_build_dir="${1}"
  local local_scratch_dir="${2}"
  local local_url="${3}"
  local abort_tag="${4}_abort"
  local credentials="${5}"

  local fdbcli="${local_build_dir}/bin/fdbcli"
  local cluster_file="${local_scratch_dir}/loopback_cluster/fdb.cluster"
  local delay
  for delay in 3 2 4 1; do
    clear_data "${local_build_dir}" "${local_scratch_dir}" || return 1
    local cancelled_before mode_before
    mode_before=$("${fdbcli}" -C "${cluster_file}" --exec "bulkload mode" 2>&1)
    cancelled_before=$("${fdbcli}" -C "${cluster_file}" --exec "bulkload history" 2>&1 | grep -c "exited with status Cancelled" || true)

    local cmd_args=("-t" "${abort_tag}" "-r" "${local_url}")
    add_base_args cmd_args "${cluster_file}" "${local_scratch_dir}"
    add_common_optional_args cmd_args "${credentials}" "bulkload" ""
    if ! "${local_build_dir}"/bin/fdbrestore start "${cmd_args[@]}"; then
      err "Start fdbrestore for the abort test failed"
      return 1
    fi
    sleep "${delay}"
    local inflight_status
    inflight_status=$("${fdbcli}" -C "${cluster_file}" --exec "bulkload status" 2>&1) || true
    if ! "${local_build_dir}"/bin/fdbrestore abort -t "${abort_tag}" --dest-cluster-file "${cluster_file}" \
      --log --logdir="${local_scratch_dir}"; then
      err "fdbrestore abort failed"
      return 1
    fi

    local history locks status mode_after
    history=$("${fdbcli}" -C "${cluster_file}" --exec "bulkload history" 2>&1)
    locks=$("${fdbcli}" -C "${cluster_file}" --exec "bulkload printlock" 2>&1)
    status=$("${fdbcli}" -C "${cluster_file}" --exec "bulkload status" 2>&1)
    local cancelled_after
    cancelled_after=$(grep -c "exited with status Cancelled" <<<"${history}" || true)
    mode_after=$("${fdbcli}" -C "${cluster_file}" --exec "bulkload mode" 2>&1)

    if output_contains "${locks}" "Total 0 locked ranges" && output_contains "${status}" "No bulk loading job is running"; then
      if (( cancelled_after > cancelled_before )); then
        # The restore holds the database locked; status has to work then.
        if ! output_contains "${inflight_status}" "is in progress"; then
          err "bulkload status did not report the running restore job"
          log "bulkload status: ${inflight_status}"
          return 1
        fi
        if [[ "${mode_after}" != "${mode_before}" ]]; then
          err "Abort left the bulkload mode as '${mode_after}', it was '${mode_before}' before the restore"
          return 1
        fi
        log "Abort ${delay}s into the restore cancelled its bulkload job and released the range lock"
        return 0
      fi
      log "No bulkload job existed ${delay}s into the restore; trying another delay"
      continue
    fi
    err "Abort ${delay}s into the restore left the bulkload job or its range lock behind"
    log "bulkload status: ${status}"
    log "bulkload printlock: ${locks}"
    return 1
  done
  err "Never caught a running bulkload job to abort"
  return 1
}

# Run simple BulkDump backup and BulkLoad restore test.
# $1 The url to use
# $2 the scratch directory
# $3 The credentials file.
# $4 build directory
# $5 encryption key file (optional)
function test_bulkdump_bulkload {
  local local_url="${1}"
  local local_scratch_dir="${2}"
  local credentials="${3}"
  local local_build_dir="${4}"
  local local_encryption_key_file="${5:-}"
  
  # Edit the url. Backup adds 'data' to the path. Need this url for cleanup.
  # When a key prefix is used the whole layout lives under the per-run unique prefix, so
  # clean up that prefix tree instead (with a trailing slash so sibling prefixes cannot
  # match).
  local edited_url
  if [[ -n "${BACKUP_URL_KEY_PREFIX}" ]]; then
    edited_url="blobstore://${host}/${BACKUP_URL_KEY_PREFIX}/?${query_str}"
  else
    edited_url=$(echo "${local_url}" | sed -e "s/ctest/data\/ctest/" )
  fi
  readonly edited_url
  REMOTE_CLEANUP_URL="${edited_url}"
  if ! s3_preclear_url "${local_build_dir}" "${local_scratch_dir}" "${edited_url}" "${credentials}"; then
    return 1
  fi
  log "Load minimal data for faster backup"
  if ! load_data "${local_build_dir}" "${local_scratch_dir}"; then
    err "Failed loading data into fdb"
    return 1
  fi
  # Use "both" mode to create BOTH range files AND SST files
  # This allows traditional restore (uses range files) and BulkLoad (uses SST files) to both work
  log "Run backup with 'both' mode (creates range files AND SST files)"
  if ! run_backup "${local_build_dir}" "${local_scratch_dir}" "${local_url}" "${TAG}" "${local_encryption_key_file}" "both" "${credentials}"; then
    err "Failed backup"
    return 1
  fi
  
  # BulkLoad validation: compare BulkLoad restore vs traditional restore
  # 1. Restore with prefix using TRADITIONAL (rangefile) mode - this is our "known good" baseline
  # 2. Clear normalKeys (original data)
  # 3. Restore to normalKeys using BULKLOAD mode
  # 4. Run audit_storage validate_restore to compare BulkLoad result vs traditional result
  # This validates that BulkLoad produces identical results to traditional restore.
  
  # Step 1: Restore with prefix using traditional rangefile mode (keep the data)
  log "Restoring with prefix using traditional rangefile mode..."
  if ! restore_with_prefix_for_validation "${local_build_dir}" "${local_scratch_dir}" "${local_url}" "${TAG}" "${local_encryption_key_file}" "rangefile" "${credentials}"; then
    err "Failed validation restore with prefix"
    return 1
  fi
  log "Traditional restore with prefix completed"
  
  # Step 2: Clear normalKeys (original data)
  log "Clear fdb normalKeys data"
  if ! clear_data "${local_build_dir}" "${local_scratch_dir}"; then
    err "Failed clear data in fdb"
    return 1
  fi
  
  # Step 3: Restore to normalKeys
  # NOTE: BulkLoad doesn't support encryption yet, so use traditional restore when encrypted
  if [[ -n "${local_encryption_key_file}" ]]; then
    log "Restore using rangefile mode (BulkLoad doesn't support encryption yet)"
    if ! run_restore "${local_build_dir}" "${local_scratch_dir}" "${local_url}" "${TAG}" "${local_encryption_key_file}" "rangefile" "${credentials}"; then
      err "Failed rangefile restore"
      return 1
    fi
    log "SKIPPING BulkLoad validation (encryption not supported by BulkLoad)"
    # Clean up the prefixed validation data
    cleanup_validation_prefix "${local_build_dir}" "${local_scratch_dir}"
  else
    log "Restore using BulkLoad mode"
    if ! run_restore "${local_build_dir}" "${local_scratch_dir}" "${local_url}" "${TAG}" "${local_encryption_key_file}" "bulkload" "${credentials}"; then
      err "Failed BulkLoad restore"
      return 1
    fi
  
    # Step 4: Run audit to compare BulkLoad-restored (normalKeys) vs traditional-restored (prefix)
    log "Running audit_storage validate_restore..."
    log "Comparing BulkLoad-restored data against traditional-restored data..."
    if ! run_validate_restore_audit "${local_build_dir}" "${local_scratch_dir}"; then
      err "Failed audit-based restore validation - BulkLoad result differs from traditional restore!"
      return 1
    fi
    log "Audit validation PASSED - BulkLoad produces identical results to traditional restore"
  
    # Step 5: Clean up the prefixed validation data
    log "Cleaning up validation prefix data..."
    cleanup_validation_prefix "${local_build_dir}" "${local_scratch_dir}"
  fi
  
  # Additional verification
  log "Verify restored data matches expected values"
  if ! verify_data "${local_build_dir}" "${local_scratch_dir}"; then
    err "Failed verification of restored data"
    return 1
  fi
  log "BulkLoad restore verification PASSED"

  if [[ -z "${local_encryption_key_file}" ]]; then
    if ! test_bulkload_restore_abort "${local_build_dir}" "${local_scratch_dir}" "${local_url}" "${TAG}" "${credentials}"; then
      return 1
    fi
  fi
  
  # Test encryption mismatches (using shared function)
  log "Testing encryption mismatches"
  test_encryption_mismatches "${local_build_dir}" "${local_scratch_dir}" "${local_url}" "${TAG}" "${local_encryption_key_file}" "${credentials}"

  if [[ -z "${local_encryption_key_file}" ]]; then
    if ! test_bulkdump_only_inspection "${local_build_dir}" "${local_scratch_dir}" "${local_url}" "${TAG}" "${credentials}"; then
      return 1
    fi
    if ! test_bulkdump_backup_status "${local_build_dir}" "${local_scratch_dir}" "${local_url}" "${TAG}" "${credentials}"; then
      return 1
    fi
  fi

  if ! test_bulk_progress_visibility "${local_build_dir}" "${local_scratch_dir}"; then
    return 1
  fi

  # Cleanup test data.
  if ! s3_cleanup_url "${local_build_dir}" "${local_scratch_dir}" "${edited_url}" "${credentials}"; then
    return 1
  fi
  log "Check for Severity=40 errors"
  if ! grep_for_severity40 "${local_scratch_dir}"; then
    err "Found Severity=40 errors in logs"
    return 1
  fi
}

# A running bulkdump job has to be visible in `bulkdump status` and in `status json`, and nothing may be reported
# once it is gone. The job is parked by turning bulkdump mode off right after submitting it.
function test_bulk_progress_visibility {
  local local_build_dir="${1}"
  local local_scratch_dir="${2}"

  local fdbcli="${local_build_dir}/bin/fdbcli"
  local cluster_file="${local_scratch_dir}/loopback_cluster/fdb.cluster"
  local dump_dir="${local_scratch_dir}/bulk_progress_dump"
  mkdir -p "${dump_dir}"

  local status_json
  status_json=$("${fdbcli}" -C "${cluster_file}" --exec "status json" 2>&1)
  if output_contains "${status_json}" '"bulk_operations"'; then
    err "status json reports bulk_operations while no bulk job exists"
    return 1
  fi

  "${fdbcli}" -C "${cluster_file}" --exec "bulkdump mode on" >/dev/null 2>&1
  "${fdbcli}" -C "${cluster_file}" --exec "bulkdump dump \"\" \\xff ${dump_dir}" >/dev/null 2>&1
  "${fdbcli}" -C "${cluster_file}" --exec "bulkdump mode off" >/dev/null 2>&1

  local status job_id
  status=$("${fdbcli}" -C "${cluster_file}" --exec "bulkdump status" 2>&1)
  if ! output_contains "${status}" "Running bulk dumping job:"; then
    err "Parked bulkdump job is not visible in bulkdump status"
    echo "${status}"
    return 1
  fi
  job_id=$(sed -n 's/^Running bulk dumping job: *//p' <<<"${status}" | head -1)
  if ! output_contains "${status}" "Batches:" || output_contains "${status}" "Tasks:"; then
    err "bulkdump status does not report batches"
    echo "${status}"
    return 1
  fi
  if ! output_contains "${status}" "Bytes:"; then
    err "bulkdump status reports no bytes"
    echo "${status}"
    return 1
  fi

  status_json=$("${fdbcli}" -C "${cluster_file}" --exec "status json" 2>&1)
  if ! output_contains "${status_json}" '"bulk_operations"' || ! output_contains "${status_json}" "${job_id}"; then
    err "status json does not report the running bulkdump job ${job_id}"
    return 1
  fi

  "${fdbcli}" -C "${cluster_file}" --exec "bulkdump cancel ${job_id}" >/dev/null 2>&1
  status_json=$("${fdbcli}" -C "${cluster_file}" --exec "status json" 2>&1)
  if output_contains "${status_json}" '"bulk_operations"'; then
    err "status json still reports bulk_operations after the job was cancelled"
    return 1
  fi
  log "bulkdump progress is visible in bulkdump status and status json"
}

# describe and query on a container that holds only bulkdump snapshots. describe has to say what the snapshots
# are, and query has to find a restore set in them: both once treated every snapshot as a range file snapshot.
# $1 build directory, $2 scratch directory, $3 backup url, $4 tag, $5 blob credentials file
function test_bulkdump_only_inspection {
  local local_build_dir="${1}"
  local local_scratch_dir="${2}"
  local only_url="${3/test_bulkdump_bulkload/test_bulkdump_only}"
  local only_tag="${4}_only"
  local credentials="${5}"

  if ! run_backup "${local_build_dir}" "${local_scratch_dir}" "${only_url}" "${only_tag}" "" "bulkdump" "${credentials}"; then
    err "Failed bulkdump-only backup"
    return 1
  fi

  local cmd_args=("-d" "${only_url}")
  add_base_args cmd_args "${local_scratch_dir}/loopback_cluster/fdb.cluster" "${local_scratch_dir}" "backup"
  add_common_optional_args cmd_args "${credentials}" "" ""
  local output
  output=$("${local_build_dir}"/bin/fdbbackup describe "${cmd_args[@]}" 2>&1) || true
  if ! output_contains "${output}" "type=bulkdump" || output_contains "${output}" "type=rangefile"; then
    err "describe did not label the bulkdump snapshot as bulkdump"
    echo "${output}"
    return 1
  fi
  output=$("${local_build_dir}"/bin/fdbbackup describe "${cmd_args[@]}" --json 2>&1) || true
  if ! output_contains "${output}" '"Type":"bulkdump"'; then
    err "describe --json did not label the bulkdump snapshot as bulkdump"
    echo "${output}"
    return 1
  fi
  if ! output=$("${local_build_dir}"/bin/fdbbackup query "${cmd_args[@]}" 2>&1) || ! output_contains "${output}" '"bulkdump_job_id"'; then
    err "query found no restore set in a restorable bulkdump backup"
    echo "${output}"
    return 1
  fi
  log "describe and query handle a bulkdump-only backup"

  s3_cleanup_url "${local_build_dir}" "${local_scratch_dir}" "$(echo "${only_url}" | sed -e "s/ctest/data\/ctest/")" "${credentials}" || true
}

# status on a running bulkdump backup. It must describe this backup's snapshot only: the rangefile CurrentSnapshot
# block is never updated for a bulkdump snapshot, and the cluster's one bulkdump job may belong to someone else.
# $1 build directory, $2 scratch directory, $3 backup url, $4 tag, $5 blob credentials file
function test_bulkdump_backup_status {
  local local_build_dir="${1}"
  local local_scratch_dir="${2}"
  local st_url="${3/test_bulkdump_bulkload/test_bulkdump_status}"
  local st_tag="${4}_status"
  local credentials="${5}"
  local fdbcli="${local_build_dir}/bin/fdbcli"
  local cluster_file="${local_scratch_dir}/loopback_cluster/fdb.cluster"

  # -z keeps the backup running after its first snapshot, which is when status shows a running backup.
  local start_args=("-t" "${st_tag}" "-d" "${st_url}" "-k" '"" \xff' "-z")
  add_base_args start_args "${cluster_file}" "${local_scratch_dir}" "backup"
  add_common_optional_args start_args "${credentials}" "bulkdump" ""
  if ! "${local_build_dir}"/bin/fdbbackup start "${start_args[@]}"; then
    err "Failed to start the bulkdump backup for the status test"
    return 1
  fi
  local status_args=("-t" "${st_tag}" "-C" "${cluster_file}" "--log" "--logdir=${local_scratch_dir}")
  local output i
  for i in $(seq 1 120); do
    sleep 5
    output=$("${local_build_dir}"/bin/fdbbackup status "${status_args[@]}" 2>&1) || true
    if output_contains "${output}" "is restorable"; then
      break
    fi
  done
  if ! output_contains "${output}" "is restorable"; then
    err "The bulkdump backup for the status test never became restorable"
    return 1
  fi

  output=$("${local_build_dir}"/bin/fdbbackup status "${status_args[@]}" --json 2>&1) || true
  if output_contains "${output}" '"CurrentSnapshot"' || ! output_contains "${output}" '"SnapshotMode":"bulkdump"'; then
    err "status --json of a bulkdump backup carried the rangefile CurrentSnapshot block"
    echo "${output}"
    return 1
  fi

  # Park a job that is not this backup's: submit it, then turn the mode off so it stays in flight.
  "${fdbcli}" -C "${cluster_file}" --exec "bulkdump mode on" > /dev/null
  "${fdbcli}" -C "${cluster_file}" --exec "bulkdump dump \"\" \\xff ${local_scratch_dir}/foreign_bulkdump" > /dev/null
  "${fdbcli}" -C "${cluster_file}" --exec "bulkdump mode off" > /dev/null
  local job_status job_id
  job_status=$("${fdbcli}" -C "${cluster_file}" --exec "bulkdump status" 2>&1)
  job_id=$(grep -oE '[0-9a-f]{32}' <<<"${job_status}" | head -1)
  if [[ -z "${job_id}" ]]; then
    err "Could not park a foreign bulkdump job for the status test: ${job_status}"
    return 1
  fi
  output=$("${local_build_dir}"/bin/fdbbackup status "${status_args[@]}" 2>&1) || true
  local json
  json=$("${local_build_dir}"/bin/fdbbackup status "${status_args[@]}" --json 2>&1) || true
  "${fdbcli}" -C "${cluster_file}" --exec "bulkdump mode on" > /dev/null
  "${fdbcli}" -C "${cluster_file}" --exec "bulkdump cancel ${job_id}" > /dev/null
  "${local_build_dir}"/bin/fdbbackup abort -t "${st_tag}" -C "${cluster_file}" --log --logdir="${local_scratch_dir}" || true
  if output_contains "${output}" "Tasks:" || output_contains "${json}" '"BulkDumpProgress"'; then
    err "status reported another bulkdump job's progress as this backup's snapshot"
    echo "${output}"
    return 1
  fi
  log "status of a bulkdump backup omits CurrentSnapshot and ignores another job's progress"
  s3_cleanup_url "${local_build_dir}" "${local_scratch_dir}" "$(echo "${st_url}" | sed -e "s/ctest/data\/ctest/")" "${credentials}" || true
}

# (test_encryption_mismatches now in tests_common.sh as test_encryption_mismatches_s3)

# set -o xtrace   # a.k.a set -x  # Set this one when debugging (or 'bash -x THIS_SCRIPT').
set -o errexit  # a.k.a. set -e
set -o nounset  # a.k.a. set -u
set -o pipefail
set -o noclobber

# Parse command line arguments (keep original - not shared)
USE_ENCRYPTION=false
USE_PARTITIONED_LOG=false  # Default to false for BulkLoad testing
PARAMS=()

while (( "$#" )); do
  case "$1" in
    --encrypt)
      USE_ENCRYPTION=true
      shift
      ;;
    --encrypt-at-random)
      USE_ENCRYPTION=$(((RANDOM % 2)) && echo true || echo false )
      shift
      ;;
    --partitioned-log-experimental)
      USE_PARTITIONED_LOG=true
      shift
      ;;
    --partitioned-log-experimental-at-random)
      USE_PARTITIONED_LOG=$(((RANDOM % 2)) && echo true || echo false )
      shift
      ;;
    -*|--*=) # unsupported flags
      err "Error: Unsupported flag $1" >&2
      exit 1
      ;;
    *) # preserve positional arguments
      PARAMS+=("$1")
      shift
      ;;
  esac
done

# Set positional arguments in their proper place
if [ ${#PARAMS[@]} -ne 0 ]; then
  set -- "${PARAMS[@]}"
fi

# Get the working directory for this script.
if ! path=$(resolve_to_absolute_path "${BASH_SOURCE[0]}"); then
  echo "Failed resolve_to_absolute_path" >&2
  exit 1
fi
if ! cwd=$( cd -P "$( dirname "${path}" )" >/dev/null 2>&1 && pwd ); then
  echo "Failed dirname on ${path}" >&2
  exit 1
fi
readonly cwd

# Use minimal data to prevent infinite backup logs (must be set BEFORE sourcing tests_common.sh)
export FDB_DATA_KEYCOUNT=10

# Source common test functions first (needed for setup_backup_test_environment)
# shellcheck source=/dev/null
if ! source "${cwd}/../../fdbclient/tests/tests_common.sh"; then
  echo "Failed to source tests_common.sh" >&2
  exit 1
fi
# shellcheck source=/dev/null
if ! source "${cwd}/backup_tests_common.sh"; then
  echo "Failed to source backup_tests_common.sh" >&2
  exit 1
fi

# Globals
TEST_SCRATCH_DIR=
# Remote URL to best-effort delete in the EXIT trap; set once the test claims its
# remote object tree so even failed runs clean up after themselves.
REMOTE_CLEANUP_URL=
readonly TAG="test_backup_bulkdump"
# Optional object key prefix for the backup URL ("prefix" parameter).  Exercised by the
# s3_backup_bulkdump_bulkload_prefix_tests ctest variant.  The value is normalized (leading
# and trailing slashes stripped) the same way the container normalizes it, and a per-run
# unique suffix is appended so concurrent runs against the same real bucket cannot delete
# each other's objects during cleanup.
_raw_key_prefix="${BACKUP_URL_KEY_PREFIX:-}"
while [[ "${_raw_key_prefix}" == /* ]]; do _raw_key_prefix="${_raw_key_prefix#/}"; done
while [[ "${_raw_key_prefix}" == */ ]]; do _raw_key_prefix="${_raw_key_prefix%/}"; done
if [[ -n "${_raw_key_prefix}" ]]; then
  # High-entropy per-run id: PIDs alone repeat across hosts/containers sharing one bucket.
  _run_nonce="$(date -u +%Y%m%dt%H%M%S)-$$-$(head -c4 /dev/urandom | od -An -tx1 | tr -d ' \n')"
  _raw_key_prefix="${_raw_key_prefix}/${_run_nonce}"
  unset _run_nonce
fi
readonly BACKUP_URL_KEY_PREFIX="${_raw_key_prefix}"
unset _raw_key_prefix

# Setup common environment (USE_S3, KNOBS, TLS_CA_FILE, clears HTTP_PROXY/HTTPS_PROXY)
setup_backup_test_environment 2
# Process command-line options.
if (( $# < 2 )) || (( $# > 3 )); then
    echo "ERROR: ${0} requires the fdb src and build directories --"
    echo "CMAKE_SOURCE_DIR and CMAKE_BINARY_DIR -- and then, optionally,"
    echo "a directory into which we write scratch test data and logs"
    echo "(otherwise we will write to subdirs under $TMPDIR). We will"
    echo "leave the download of seaweed this directory for other"
    echo "tests to find if they need it. Otherwise, we clean everything"
    echo "else up on our way out."
    echo "Example: ${0} ./foundationdb ./build_output ./scratch_dir [--encrypt]"
    exit 1
fi
if ! source_dir=$(is_fdb_source_dir "${1}"); then
  err "${1} is not an fdb source directory"
  exit 1
fi
readonly source_dir
readonly build_dir="${2}"
if [[ ! -d "${build_dir}" ]]; then
  err "${build_dir} is not a directory"
  exit 1
fi
scratch_dir="${TMPDIR:-/tmp}"
if (( $# == 3 )); then
  scratch_dir="${3}"
fi
readonly scratch_dir

# Create encryption key file if needed
ENCRYPTION_KEY_FILE=""
if [[ "${USE_ENCRYPTION}" == "true" ]]; then
  log "Enabling encryption for backups"
  # Per-run unique name so concurrently running ctest variants cannot clobber each
  # other's key while a restore still needs it.
  ENCRYPTION_KEY_FILE="${scratch_dir}/test_encryption_key_file.$$"
  create_encryption_key_file "${ENCRYPTION_KEY_FILE}"
  log "Created encryption key file at ${ENCRYPTION_KEY_FILE}"
else
  log "Using plaintext for backups"
fi
readonly ENCRYPTION_KEY_FILE
readonly USE_PARTITIONED_LOG

# Setup S3/MockS3 environment using common function
readonly temp_dir_prefix="mocks3_backup_test"
readonly url_path_prefix="ctests/$$"
setup_s3_environment "${build_dir}" "${scratch_dir}" "${temp_dir_prefix}"

# Startup fdb cluster and backup agent with BulkLoad knobs
# Use 2 storage servers so BulkLoad can find a different server than the BulkDump source
setup_fdb_cluster_with_backup "${source_dir}" "${build_dir}" "${TEST_SCRATCH_DIR}" 2 \
  "--knob_shard_encode_location_metadata=1" "--knob_enable_read_lock_on_range=1" "--knob_blobstore_encryption_type=aws:kms"

# Run tests.  The prefixed variant uses its own container name so bucket-root state from
# the non-prefixed variant cannot interfere when both run against the same real bucket.
test="test_bulkdump_bulkload"
if [[ -n "${BACKUP_URL_KEY_PREFIX}" ]]; then
  test="test_bulkdump_bulkload_prefixed"
fi
url="blobstore://${host}/${url_path_prefix}/${test}?${query_str}"
if [[ -n "${BACKUP_URL_KEY_PREFIX}" ]]; then
  log "Using backup URL key prefix: ${BACKUP_URL_KEY_PREFIX}"
  url="${url}&prefix=${BACKUP_URL_KEY_PREFIX}"
fi
test_bulkdump_bulkload "${url}" "${TEST_SCRATCH_DIR}" "${blob_credentials_file}" "${build_dir}" "${ENCRYPTION_KEY_FILE}"
log_test_result $? "test_bulkdump_bulkload"
