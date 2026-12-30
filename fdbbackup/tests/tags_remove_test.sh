#!/usr/bin/env bash
#
# tags_remove_test.sh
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
# Test 'fdbbackup tags --remove'.
#
# 1. Starts MockS3Server, a cluster and a backup_agent, and loads some data.
# 2. Checks that a running backup, and an aborted one whose container still holds
#    a restorable snapshot, are refused, and that the aborted one is removed once
#    its container is deleted.
# 3. Checks that a completed backup is removed together with its last restorable
#    version.
# 4. Checks that two backups sharing a log space are handled independently, and
#    that --force removes a running backup.
# 5. Checks that an unknown tag is reported as not found, and that invalid
#    option combinations are rejected.
#
# Usage:
#   tags_remove_test.sh <source_dir> <build_dir> [scratch_dir]

trap "exit 1" HUP INT PIPE QUIT TERM
trap cleanup EXIT

function cleanup {
  if cleanup_with_preserve_check; then
    return 0
  fi
  if type shutdown_fdb_cluster &> /dev/null; then
    shutdown_fdb_cluster
  fi
  if type shutdown_mocks3 &> /dev/null; then
    shutdown_mocks3
  fi
  if [[ -n "${TEST_SCRATCH_DIR:-}" ]] && [[ -d "${TEST_SCRATCH_DIR}" ]]; then
    rm -rf "${TEST_SCRATCH_DIR}"
  fi
}

# Resolve passed in reference to an absolute path.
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

# Starts a backup.
# $1 tag, $2 url, $3+ extra fdbbackup args
function start_backup {
  local tag="${1}"
  local backup_url="${2}"
  shift 2
  "${build_dir}/bin/fdbbackup" start -C "${cluster_file}" -t "${tag}" -d "${backup_url}" \
    --blob-credentials "${blob_credentials_file}" \
    --log --logdir="${TEST_SCRATCH_DIR}" "${KNOBS[@]}" "$@"
}

# Waits until 'fdbbackup describe' reports a restorable snapshot in a container.
# $1 container url, $2 timeout in seconds
function wait_for_restorable_snapshot {
  local container_url="${1}"
  local timeout="${2}"
  local start=${SECONDS}
  local output=
  while (( SECONDS - start < timeout )); do
    output=$("${build_dir}/bin/fdbbackup" describe -d "${container_url}" \
      --blob-credentials "${blob_credentials_file}" "${KNOBS[@]}" 2>&1) || true
    if output_contains "${output}" "restorable=true"; then
      return 0
    fi
    sleep 1
  done
  err "No restorable snapshot appeared in ${container_url}: ${output}"
  return 1
}

# Deletes a container with 'fdbbackup delete'.
# $1 container url
function delete_container {
  "${build_dir}/bin/fdbbackup" delete -d "${1}" \
    --blob-credentials "${blob_credentials_file}" "${KNOBS[@]}"
}

# Runs 'fdbbackup tags --remove -t $1 $2...'. Leaves stdout and stderr in OUTPUT and
# the exit code in RC.
OUTPUT=
RC=0
function run_tags_remove {
  local tag="${1}"
  shift
  RC=0
  OUTPUT=$("${build_dir}/bin/fdbbackup" tags --remove -C "${cluster_file}" -t "${tag}" "$@" \
    --log --logdir="${TEST_SCRATCH_DIR}" 2>&1) || RC=$?
  log "tags --remove -t ${tag} $* (rc=${RC}):"$'\n'"${OUTPUT}"
}

# Succeeds if 'fdbbackup tags' lists the tag.
# $1 tag
function tag_is_listed {
  local output
  output=$("${build_dir}/bin/fdbbackup" tags -C "${cluster_file}" \
    --log --logdir="${TEST_SCRATCH_DIR}" 2>&1) || true
  grep -Fxq -- "${1}" <<< "${output}"
}

# Prints what fdbcli says about the stored last restorable version of the tag. Both parts of the key are tuple byte
# strings (type 0x01), because FileBackupAgent packs them from a StringRef.
# $1 tag
function last_restorable_lookup {
  "${build_dir}/bin/fdbcli" -C "${cluster_file}" --exec \
    "option on ACCESS_SYSTEM_KEYS; get \\xff\\x02/backup-agent/\\x01last_restorable\\x00\\x01${1}\\x00" 2>&1 || true
}

# Succeeds if the last restorable version of the tag is stored in the cluster.
# $1 tag
function last_restorable_exists {
  output_contains "$(last_restorable_lookup "${1}")" "' is \`"
}

# Checks that 'fdbbackup $2...' fails and prints $1. Needs no cluster.
# $1 expected message, $2+ fdbbackup args
function expect_failure {
  local message="${1}"
  shift
  local rc=0
  local output
  output=$("${build_dir}/bin/fdbbackup" "$@" 2>&1) || rc=$?
  if (( rc == 0 )); then
    err "Expected 'fdbbackup $*' to fail, but it exited 0: ${output}"
    return 1
  fi
  if ! output_contains "${output}" "${message}"; then
    err "Expected 'fdbbackup $*' to print '${message}', got: ${output}"
    return 1
  fi
}

function test_tags_remove_output {
  log "Start backup on tag ${TAG}"
  if ! start_backup "${TAG}" "${url}" -z; then
    err "Failed to start backup ${TAG}"
    return 1
  fi

  run_tags_remove "${TAG}"
  if (( RC == 0 )) ||
      ! output_contains "${OUTPUT}" "Refusing to remove tag" ||
      ! output_contains "${OUTPUT}" "the backup is runnable"; then
    err "Expected the running backup to be refused (rc=${RC}): ${OUTPUT}"
    return 1
  fi
  log "Running backup refused as expected"

  log "Wait for ${TAG} to upload a restorable snapshot, then abort it"
  if ! wait_for_restorable_snapshot "${url}" 60; then
    return 1
  fi
  if ! "${build_dir}/bin/fdbbackup" abort -C "${cluster_file}" -t "${TAG}" \
      --log --logdir="${TEST_SCRATCH_DIR}"; then
    err "Failed to abort backup ${TAG}"
    return 1
  fi

  run_tags_remove "${TAG}"
  if (( RC == 0 )) ||
      output_contains "${OUTPUT}" "the backup is runnable" ||
      ! output_contains "${OUTPUT}" "Refusing to remove tag" ||
      ! output_contains "${OUTPUT}" "the container still has a restorable snapshot"; then
    err "Expected the aborted backup to be refused for its container data only (rc=${RC}): ${OUTPUT}"
    return 1
  fi
  log "Aborted backup with container data refused as expected"

  log "Delete the container of ${TAG}"
  if ! delete_container "${url}"; then
    err "Failed to delete the container of ${TAG}"
    return 1
  fi

  local had_last_restorable=no
  if last_restorable_exists "${TAG}"; then
    had_last_restorable=yes
  fi
  log "The last restorable version of ${TAG} is stored before removal: ${had_last_restorable}"

  run_tags_remove "${TAG}"
  if (( RC != 0 )) || ! output_contains "${OUTPUT}" "Removed tag"; then
    err "Expected the aborted backup with a deleted container to be removed (rc=${RC}): ${OUTPUT}"
    return 1
  fi
  if tag_is_listed "${TAG}"; then
    err "Tag ${TAG} is still listed after it was removed"
    return 1
  fi
  if last_restorable_exists "${TAG}"; then
    err "The last restorable version of ${TAG} is still stored after the tag was removed"
    return 1
  fi
  log "Aborted backup with a deleted container was removed as expected"

  run_tags_remove "${TAG}"
  if (( RC != 0 )) || ! output_contains "${OUTPUT}" "No backup tag \`${TAG}' was found."; then
    err "Expected removing ${TAG} a second time to find nothing (rc=${RC}): ${OUTPUT}"
    return 1
  fi
  log "Removing a removed tag found nothing, as expected"

  run_tags_remove "no_such_tag"
  if (( RC != 0 )) || ! output_contains "${OUTPUT}" "No backup tag \`no_such_tag' was found."; then
    err "Unexpected output for an unknown tag (rc=${RC}): ${OUTPUT}"
    return 1
  fi
  log "Unknown tag reported as expected"
}

function test_option_validation {
  expect_failure "--remove requires a tag" tags --remove || return 1
  expect_failure "-t is only valid with --remove" tags -t "${TAG}" || return 1
  expect_failure "--force is only valid with --remove" tags --force || return 1
  log "Invalid option combinations rejected as expected"
}

# A backup that stops once it is restorable completes with its last restorable version recorded in the cluster.
# Removing its tag has to clear that version too.
function test_completed_backup {
  log "Start backup ${TAG_C}, which stops when it is restorable, and wait for it to complete"
  if ! timeout 120 "${build_dir}/bin/fdbbackup" start -C "${cluster_file}" -t "${TAG_C}" -d "${url_c}" \
      --blob-credentials "${blob_credentials_file}" \
      --log --logdir="${TEST_SCRATCH_DIR}" "${KNOBS[@]}" -w; then
    err "Backup ${TAG_C} did not complete"
    return 1
  fi

  if ! last_restorable_exists "${TAG_C}"; then
    err "Expected the completed backup ${TAG_C} to have a last restorable version, so this test would check nothing: $(last_restorable_lookup "${TAG_C}")"
    return 1
  fi
  log "The last restorable version of ${TAG_C} is stored"

  run_tags_remove "${TAG_C}"
  if (( RC == 0 )) ||
      output_contains "${OUTPUT}" "the backup is runnable" ||
      ! output_contains "${OUTPUT}" "the container still has a restorable snapshot"; then
    err "Expected the completed backup ${TAG_C} to be refused for its container data only (rc=${RC}): ${OUTPUT}"
    return 1
  fi
  if ! last_restorable_exists "${TAG_C}"; then
    err "The last restorable version of ${TAG_C} disappeared although its removal was refused"
    return 1
  fi

  if ! delete_container "${url_c}"; then
    err "Failed to delete the container of ${TAG_C}"
    return 1
  fi
  run_tags_remove "${TAG_C}"
  if (( RC != 0 )) || ! output_contains "${OUTPUT}" "Removed tag"; then
    err "Expected the completed backup ${TAG_C} with a deleted container to be removed (rc=${RC}): ${OUTPUT}"
    return 1
  fi
  if tag_is_listed "${TAG_C}"; then
    err "Tag ${TAG_C} is still listed after it was removed"
    return 1
  fi
  if last_restorable_exists "${TAG_C}"; then
    err "The last restorable version of ${TAG_C} is still stored after the tag was removed"
    return 1
  fi
  log "Completed backup removed together with its last restorable version"
}

# Prints how many key ranges have a log space registered. Backups on the same key range share one entry.
function count_shared_log_ranges {
  local output
  output=$("${build_dir}/bin/fdbcli" -C "${cluster_file}" --exec \
    'option on ACCESS_SYSTEM_KEYS; getrange \xff\x02/sharedLogRangesConfig/destUidLookup/ \xff\x02/sharedLogRangesConfig/destUidLookup0' 2>&1) || true
  grep -c "' is \`" <<< "${output}" || true
}

# Two backups on the same key range share one log space (destUid). Neither may be blocked from
# removal by log data that may belong to the other, but a runnable one is still refused.
function test_shared_log_space {
  log "Start backups ${TAG_A} and ${TAG_B} on the same key range"
  local ranges_before
  ranges_before=$(count_shared_log_ranges)
  if ! start_backup "${TAG_A}" "${url_a}" -z; then
    err "Failed to start backup ${TAG_A}"
    return 1
  fi
  if ! start_backup "${TAG_B}" "${url_b}" -z; then
    err "Failed to start backup ${TAG_B}"
    return 1
  fi

  local ranges_after
  ranges_after=$(count_shared_log_ranges)
  if (( ranges_after - ranges_before != 1 )); then
    err "Expected ${TAG_A} and ${TAG_B} to share one log space, but ${ranges_before} ranges became ${ranges_after}"
    return 1
  fi
  log "Both backups share one log space"

  log "Abort backup ${TAG_A}, leaving ${TAG_B} running"
  if ! wait_for_restorable_snapshot "${url_a}" 60; then
    return 1
  fi
  if ! "${build_dir}/bin/fdbbackup" abort -C "${cluster_file}" -t "${TAG_A}" \
      --log --logdir="${TEST_SCRATCH_DIR}"; then
    err "Failed to abort backup ${TAG_A}"
    return 1
  fi
  if ! delete_container "${url_a}"; then
    err "Failed to delete the container of ${TAG_A}"
    return 1
  fi

  run_tags_remove "${TAG_A}"
  if (( RC != 0 )) || ! output_contains "${OUTPUT}" "Removed tag"; then
    err "Expected the aborted backup ${TAG_A} to be removed (rc=${RC}): ${OUTPUT}"
    return 1
  fi
  if tag_is_listed "${TAG_A}" || ! tag_is_listed "${TAG_B}"; then
    err "Expected only ${TAG_B} to be listed after removing ${TAG_A}"
    return 1
  fi
  run_tags_remove "${TAG_B}"
  if (( RC == 0 )) || ! output_contains "${OUTPUT}" "the backup is runnable"; then
    err "Expected the running backup ${TAG_B} to be refused (rc=${RC}): ${OUTPUT}"
    return 1
  fi
  if ! tag_is_listed "${TAG_B}"; then
    err "Tag ${TAG_B} disappeared although its removal was refused"
    return 1
  fi
  log "Shared log space handled as expected"

  run_tags_remove "${TAG_B}" --force
  if (( RC != 0 )) ||
      ! output_contains "${OUTPUT}" "Skipped (--force): the backup is runnable" ||
      ! output_contains "${OUTPUT}" "Removed tag"; then
    err "Expected --force to remove the running backup ${TAG_B} (rc=${RC}): ${OUTPUT}"
    return 1
  fi
  if tag_is_listed "${TAG_B}"; then
    err "Tag ${TAG_B} is still listed after a forced removal"
    return 1
  fi
  log "Forced removal handled as expected"
}

set -o errexit
set -o nounset
set -o pipefail
set -o noclobber

if ! path=$(resolve_to_absolute_path "${BASH_SOURCE[0]}"); then
  echo "Failed resolve_to_absolute_path" >&2
  exit 1
fi
if ! cwd=$( cd -P "$( dirname "${path}" )" >/dev/null 2>&1 && pwd ); then
  echo "Failed dirname on ${path}" >&2
  exit 1
fi
readonly cwd

# Keep the data set small; this must be set before sourcing tests_common.sh.
export FDB_DATA_KEYCOUNT=10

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

if (( $# < 2 )) || (( $# > 3 )); then
  echo "ERROR: ${0} requires the fdb src and build directories --"
  echo "CMAKE_SOURCE_DIR and CMAKE_BINARY_DIR -- and then, optionally,"
  echo "a directory into which we write scratch test data and logs"
  echo "(otherwise we will write to subdirs under \$TMPDIR)."
  echo "Example: ${0} ./foundationdb ./build_output ./scratch_dir"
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

TEST_SCRATCH_DIR=
readonly TAG="tags_remove"
readonly TAG_A="tags_remove_a"
readonly TAG_B="tags_remove_b"
readonly TAG_C="tags_remove_c"

USE_S3=false
unset GCS_FDB_BUCKET GCS_APPLICATION_TOKEN
setup_backup_test_environment 1
setup_s3_environment "${build_dir}" "${scratch_dir}" "mocks3_tags_remove"
readonly cluster_file="${TEST_SCRATCH_DIR}/loopback_cluster/fdb.cluster"
readonly url="blobstore://${host}/ctests/$$/tags_remove?${query_str}"
readonly url_a="blobstore://${host}/ctests/$$/tags_remove_a?${query_str}"
readonly url_b="blobstore://${host}/ctests/$$/tags_remove_b?${query_str}"
readonly url_c="blobstore://${host}/ctests/$$/tags_remove_c?${query_str}"

# shellcheck source=/dev/null
if ! source "${cwd}/../../fdbclient/tests/fdb_cluster_fixture.sh"; then
  err "Failed to source fdb_cluster_fixture.sh"
  exit 1
fi
if ! start_fdb_cluster "${source_dir}" "${build_dir}" "${TEST_SCRATCH_DIR}" 1; then
  err "Failed start FDB cluster"
  exit 1
fi
log "FDB cluster is up"
if ! start_backup_agent "${build_dir}" "${TEST_SCRATCH_DIR}" "${KNOBS[@]}"; then
  err "Failed start backup_agent"
  exit 1
fi
log "Backup_agent is up"
if ! load_data "${build_dir}" "${TEST_SCRATCH_DIR}"; then
  err "Failed to load data"
  exit 1
fi

rc=0
test_option_validation || rc=$?
log_test_result "${rc}" "test_option_validation"
if (( rc == 0 )); then
  test_tags_remove_output || rc=$?
  log_test_result "${rc}" "test_tags_remove_output"
fi
if (( rc == 0 )); then
  test_completed_backup || rc=$?
  log_test_result "${rc}" "test_completed_backup"
fi
if (( rc == 0 )); then
  test_shared_log_space || rc=$?
  log_test_result "${rc}" "test_shared_log_space"
fi
exit "${rc}"
