include(AddFdbTest)

# Copy the fdb_test_runner package to the build dir, along with fdb_version.py
# generated with this build's versions, for the venv to install from there.
# "pyproject.toml" is used as proxy-marker for whether dir is up-to-date.
set(test_runner_src_dir ${PROJECT_SOURCE_DIR}/tests/TestRunner)
set(test_runner_pkg_dir ${PROJECT_BINARY_DIR}/tests/TestRunner)
file(GLOB_RECURSE test_runner_srcs ${test_runner_src_dir}/*.py)
add_custom_command(
  OUTPUT  ${test_runner_pkg_dir}/pyproject.toml
  DEPENDS ${test_runner_src_dir}/pyproject.toml ${test_runner_srcs}
  COMMAND ${CMAKE_COMMAND} -E copy_directory ${test_runner_src_dir} ${test_runner_pkg_dir}
  COMMENT "copy TestRunner")
configure_file(${test_runner_src_dir}/fdb_version.py.cmake ${test_runner_pkg_dir}/fdb_test_runner/fdb_version.py)
add_custom_target(test_runner_package ALL DEPENDS ${test_runner_pkg_dir}/pyproject.toml)

# Used for ENABLE_SIMULATION_TESTS
set(TestRunner "${test_runner_pkg_dir}/run_test_runner.py")

# Test for setting up Python venv for client tests.
# Adding this test as a fixture to another test allows the use of non-native Python packages within client test scripts
# by installing dependencies from requirements.txt
set(test_venv_cmd "")
string(APPEND test_venv_cmd "${Python3_EXECUTABLE} -m venv ${test_venv_dir} ")
string(APPEND test_venv_cmd "&& ${test_venv_activate} ")
string(APPEND test_venv_cmd "&& pip install --retries 9 -r ${CMAKE_SOURCE_DIR}/tests/TestRunner/requirements.txt ")
string(APPEND test_venv_cmd "&& pip install ${test_runner_pkg_dir} ")
string(APPEND test_venv_cmd "&& pip install ${CMAKE_BINARY_DIR}/bindings/python ")

# The module is also included by fdbcli; register this shared fixture only once.
add_test(
  NAME test_venv_setup
  COMMAND bash -c ${test_venv_cmd}
  WORKING_DIRECTORY ${CMAKE_CURRENT_BINARY_DIR})
set_tests_properties(test_venv_setup PROPERTIES FIXTURES_SETUP test_virtual_env_setup TIMEOUT 120)
set_tests_properties(test_venv_setup PROPERTIES RESOURCE_LOCK TEST_VENV_SETUP)

# We need some variables to configure the test setup
set(ENABLE_BUGGIFY ON CACHE BOOL "Enable buggify for tests")
set(ENABLE_SIMULATION_TESTS OFF CACHE BOOL "Enable simulation tests (useful if you can't run Joshua)")
set(ENABLE_LONG_RUNNING_TESTS OFF CACHE BOOL "Add a long running tests package")
set(RUN_IGNORED_TESTS OFF CACHE BOOL "Run tests that are marked for ignore")
set(TEST_KEEP_LOGS "FAILED" CACHE STRING "Which logs to keep (NONE, FAILED, ALL)")
set(TEST_KEEP_SIMDIR "NONE" CACHE STRING "Which simfdb directories to keep (NONE, FAILED, ALL)")
set(TEST_AGGREGATE_TRACES "NONE" CACHE STRING "Create aggregated trace files (NONE, FAILED, ALL)")
set(TEST_LOG_FORMAT "xml" CACHE STRING "Format for test trace files (xml, json)")
set(TEST_INCLUDE ".*" CACHE STRING "Include only tests that match the given regex")
set(TEST_EXCLUDE ".^" CACHE STRING "Exclude all tests matching the given regex")

if(WITH_PYTHON)
  add_test(NAME testrunner/restart_test_policy
    COMMAND $<TARGET_FILE:Python3::Interpreter>
      ${PROJECT_SOURCE_DIR}/tests/TestRunner/tests/test_restart_test_policy.py)
  set_tests_properties(testrunner/restart_test_policy PROPERTIES LABELS "unit;testrunner" TIMEOUT 30)

  # For the restart test, prefer an installed fdbserver from an older stable release
  # to exercise upgrade paths from existing on-disk state. If it is unavailable,
  # the current build is used instead.
  find_program(OLD_FDBSERVER_BINARY
    fdbserver-7.1.69 fdbserver fdbserver.exe
    HINTS /opt/foundationdb/old/7.1.69/bin/ /opt/foundationdb/old /usr/sbin /usr/libexec /usr/local/sbin /usr/local/libexec)
  if(OLD_FDBSERVER_BINARY)
    message(STATUS "Use old fdb at ${OLD_FDBSERVER_BINARY}")
  else()
    if(WIN32)
      set(fdbserver_location ${CMAKE_BINARY_DIR}/bin/fdbserver.exe)
    else()
      set(fdbserver_location ${CMAKE_BINARY_DIR}/bin/fdbserver)
    endif()

    set(OLD_FDBSERVER_BINARY ${fdbserver_location} CACHE FILEPATH "Old fdbserver binary" FORCE)

    message(WARNING "\
  No old fdbserver binary found - using ${fdbserver_location} \
  It is recommended to install the current stable version from https://github.com/apple/foundationdb/releases \
  Or provide a path to another fdbserver")
  endif()

  configure_file(${PROJECT_SOURCE_DIR}/tests/CTestCustom.ctest.cmake ${PROJECT_BINARY_DIR}/CTestCustom.ctest @ONLY)

  set(MULTIREGION_IGNORE_PATTERNS "")

  if (NO_MULTIREGION_TEST)
      list(APPEND MULTIREGION_IGNORE_PATTERNS "${CMAKE_CURRENT_SOURCE_DIR}/fast/ValidateStorage\\.toml$")
      list(APPEND MULTIREGION_IGNORE_PATTERNS "${CMAKE_CURRENT_SOURCE_DIR}/rare/DcLag\\.toml$")
      list(APPEND MULTIREGION_IGNORE_PATTERNS "${CMAKE_CURRENT_SOURCE_DIR}/rare/ClogRemoteTLog\\.toml$")
      list(APPEND MULTIREGION_IGNORE_PATTERNS "${CMAKE_CURRENT_SOURCE_DIR}/rare/FailoverWithSSLag\\.toml$")
      list(APPEND MULTIREGION_IGNORE_PATTERNS "${CMAKE_CURRENT_SOURCE_DIR}/fast/KillRegionCycle\\.toml$")
      list(APPEND MULTIREGION_IGNORE_PATTERNS "${CMAKE_CURRENT_SOURCE_DIR}/fast/KillRegionCycleLeaderMonitor\\.toml$")
      list(APPEND MULTIREGION_IGNORE_PATTERNS "${CMAKE_CURRENT_SOURCE_DIR}/slow/GcGenerations\\.toml$")
      list(APPEND MULTIREGION_IGNORE_PATTERNS "${CMAKE_CURRENT_SOURCE_DIR}/slow/DiskFailureCycle\\.toml$")
  endif()

  if (NO_RESTART_TEST)
      list(APPEND MULTIREGION_IGNORE_PATTERNS "${CMAKE_CURRENT_SOURCE_DIR}/restarting/.*")
  endif()

  configure_testing(TEST_DIRECTORY "${CMAKE_CURRENT_SOURCE_DIR}"
      ERROR_ON_ADDITIONAL_FILES
      IGNORE_PATTERNS ".*/CMakeLists.txt" ".*/requirements.txt" ".*/pyproject.toml" ".*\\.egg-info/.*" ${MULTIREGION_IGNORE_PATTERNS})

  add_fdb_test(TEST_FILES AsyncFileCorrectness.txt UNIT IGNORE)
  add_fdb_test(TEST_FILES AsyncFileMix.txt UNIT IGNORE)
  add_fdb_test(TEST_FILES AsyncFileRead.txt UNIT IGNORE)
  add_fdb_test(TEST_FILES AsyncFileReadRandom.txt UNIT IGNORE)
  add_fdb_test(TEST_FILES AsyncFileWrite.txt UNIT IGNORE)
  add_fdb_test(TEST_FILES BackupContainers.txt IGNORE)
  add_fdb_test(TEST_FILES s3VersionHeaders.txt IGNORE)
  add_fdb_test(TEST_FILES BandwidthThrottle.txt IGNORE)
  add_fdb_test(TEST_FILES BigInsert.txt IGNORE)
  add_fdb_test(TEST_FILES ConsistencyCheck.txt IGNORE)
  add_fdb_test(TEST_FILES DDMetricsExclude.txt IGNORE)
  add_fdb_test(TEST_FILES DDSketch.txt IGNORE)
  add_fdb_test(TEST_FILES DataDistributionMetrics.txt IGNORE)
  add_fdb_test(TEST_FILES DiskDurability.txt IGNORE)
  add_fdb_test(TEST_FILES FileSystem.txt IGNORE)
  add_fdb_test(TEST_FILES Happy.txt IGNORE)
  add_fdb_test(TEST_FILES Mako.txt IGNORE)
  add_fdb_test(TEST_FILES IncrementalDelete.txt IGNORE)
  add_fdb_test(TEST_FILES KVStoreMemTest.txt UNIT IGNORE)
  add_fdb_test(TEST_FILES KVStoreReadMostly.txt UNIT IGNORE)
  add_fdb_test(TEST_FILES KVStoreTest.txt UNIT IGNORE)
  add_fdb_test(TEST_FILES KVStoreTestRead.txt UNIT IGNORE)
  add_fdb_test(TEST_FILES KVStoreTestWrite.txt UNIT IGNORE)
  add_fdb_test(TEST_FILES KVStoreValueSize.txt UNIT IGNORE)
  add_fdb_test(TEST_FILES LayerStatusMerge.txt IGNORE)
  add_fdb_test(TEST_FILES PureNetwork.txt IGNORE)
  add_fdb_test(TEST_FILES RRW2500.txt IGNORE)
  add_fdb_test(TEST_FILES RandomRead.txt IGNORE)
  add_fdb_test(TEST_FILES RandomRangeRead.txt IGNORE)
  add_fdb_test(TEST_FILES RandomReadWrite.txt IGNORE)
  add_fdb_test(TEST_FILES ReadAbsent.txt IGNORE)
  add_fdb_test(TEST_FILES ReadAfterWrite.txt IGNORE)
  add_fdb_test(TEST_FILES ReadHalfAbsent.txt IGNORE)
  add_fdb_test(TEST_FILES RedwoodCorrectnessUnits.txt IGNORE)
  add_fdb_test(TEST_FILES RedwoodCorrectnessBTree.txt IGNORE)
  add_fdb_test(TEST_FILES RedwoodCorrectnessPager.txt IGNORE)
  add_fdb_test(TEST_FILES RedwoodCorrectness.txt IGNORE)
  add_fdb_test(TEST_FILES RedwoodPerfTests.txt IGNORE)
  add_fdb_test(TEST_FILES RedwoodPerfSet.txt IGNORE)
  add_fdb_test(TEST_FILES RedwoodPerfPrefixCompression.txt IGNORE)
  add_fdb_test(TEST_FILES RedwoodPerfSequentialInsert.txt IGNORE)
  add_fdb_test(TEST_FILES RedwoodPerfRandomRangeScans.txt IGNORE)
  add_fdb_test(TEST_FILES RocksDBTest.txt IGNORE)
  add_fdb_test(TEST_FILES S3BlobStore.txt IGNORE)
  add_fdb_test(TEST_FILES SampleNoSimAttrition.txt IGNORE)

  if(NOT USE_UBSAN) # TODO re-enable in UBSAN after https://github.com/apple/foundationdb/issues/2410 is resolved
    add_fdb_test(TEST_FILES SimpleExternalTest.txt)
    add_fdb_test(TEST_FILES ExternalWorkloadDatabaseLifetime.txt)
  else()
    add_fdb_test(TEST_FILES SimpleExternalTest.txt IGNORE)
    add_fdb_test(TEST_FILES ExternalWorkloadDatabaseLifetime.txt IGNORE)
  endif()

  add_fdb_test(TEST_FILES noSim/SlowTask.txt IGNORE)
  add_fdb_test(TEST_FILES SpecificUnitTest.txt IGNORE)
  add_fdb_test(TEST_FILES StorageMetricsSampleTests.txt IGNORE)
  add_fdb_test(TEST_FILES WorkerTests.txt IGNORE)
  add_fdb_test(TEST_FILES ClusterControllerTests.txt IGNORE)
  add_fdb_test(TEST_FILES StorageServerInterface.txt)
  add_fdb_test(TEST_FILES StreamingWrite.txt IGNORE)
  add_fdb_test(TEST_FILES SystemData.txt)
  add_fdb_test(TEST_FILES ThreadSafety.txt IGNORE)
  add_fdb_test(TEST_FILES TraceEventMetrics.txt IGNORE)
  add_fdb_test(TEST_FILES default.txt IGNORE)
  add_fdb_test(TEST_FILES errors.txt IGNORE)
  add_fdb_test(TEST_FILES fail.txt IGNORE)
  add_fdb_test(TEST_FILES killall.txt IGNORE)
  add_fdb_test(TEST_FILES latency.txt IGNORE)
  add_fdb_test(TEST_FILES performance-fs.txt IGNORE)
  add_fdb_test(TEST_FILES performance.txt IGNORE)
  add_fdb_test(TEST_FILES ping.TXT IGNORE)
  add_fdb_test(TEST_FILES pingServers.TXT IGNORE)
  add_fdb_test(TEST_FILES pt.TXT IGNORE)
  add_fdb_test(TEST_FILES randomSelector.txt IGNORE)
  add_fdb_test(TEST_FILES selectorCorrectness.txt IGNORE)
  add_fdb_test(TEST_FILES IThreadPool.txt IGNORE)
  add_fdb_test(TEST_FILES PerfUnitTests.toml IGNORE)
  add_fdb_test(TEST_FILES fast/AtomicBackupCorrectness.toml)
  add_fdb_test(TEST_FILES fast/AtomicBackupToDBCorrectness.toml)
  add_fdb_test(TEST_FILES fast/AtomicOps.toml)
  add_fdb_test(TEST_FILES fast/AtomicOpsApiCorrectness.toml)
  add_fdb_test(TEST_FILES fast/AutomaticIdempotency.toml)
  add_fdb_test(TEST_FILES fast/BackupAzureBlobCorrectness.toml IGNORE)
  add_fdb_test(TEST_FILES fast/BackupS3BlobCorrectness.toml)
  add_fdb_test(TEST_FILES fast/BackupS3BlobCorrectnessRejectOverwrites.toml)
  add_fdb_test(TEST_FILES fast/S3OverwriteRejection.toml)
  add_fdb_test(TEST_FILES slow/BackupS3BlobCorrectnessHeavyChaos.toml)
  add_fdb_test(TEST_FILES fast/BackupCorrectness.toml)
  add_fdb_test(TEST_FILES fast/BackupCorrectnessClean.toml)
  add_fdb_test(TEST_FILES fast/LegacyPartitionedBackup.toml)
  add_fdb_test(TEST_FILES fast/BackupLogGap.toml)
  add_fdb_test(TEST_FILES fast/BackupRestoreRangeOptions.toml)
  add_fdb_test(TEST_FILES fast/BackupRestoreVersionOption.toml)
  add_fdb_test(TEST_FILES fast/MultiBackupCorrectness.toml)
  add_fdb_test(TEST_FILES fast/MultiBackupS3BlobCorrectness.toml)
  add_fdb_test(TEST_FILES fast/BackupToDBCorrectness.toml)
  add_fdb_test(TEST_FILES fast/BackupToDBCorrectnessClean.toml)
  add_fdb_test(TEST_FILES fast/RestoreValidation.toml)
  add_fdb_test(TEST_FILES fast/RangeDigestValidation.toml)
  add_fdb_test(TEST_FILES fast/RangeDigestProgressRows.toml)

  add_fdb_test(TEST_FILES fast/BulkDumping.toml)
  add_fdb_test(TEST_FILES slow/BulkDumpingS3.toml)
  add_fdb_test(TEST_FILES slow/BulkDumpingS3WithChaos.toml)
  add_fdb_test(TEST_FILES slow/BackupS3BlobBulkLoadRestore.toml)
  add_fdb_test(TEST_FILES slow/BackupRestoreVersionOptionBulkLoad.toml)
  add_fdb_test(TEST_FILES slow/BackupS3BlobBulkLoadRestoreWithChaos.toml)
  add_fdb_test(TEST_FILES slow/BackupS3BlobBulkLoadRestoreKeyRange.toml)
  add_fdb_test(TEST_FILES slow/BackupS3BlobBulkLoadIncrementalRejected.toml)
  add_fdb_test(TEST_FILES slow/BackupS3BlobBulkLoadPartitionedLog.toml)
  add_fdb_test(TEST_FILES slow/BackupS3BlobBulkLoadRestoreJobIncomplete.toml)
  add_fdb_test(TEST_FILES slow/BackupS3BlobBulkLoadRestoreDatasetIncomplete.toml)
  add_fdb_test(TEST_FILES fast/BulkLoading.toml)
  add_fdb_test(TEST_FILES fast/BulkLoadingDestTeamFailure.toml)
  add_fdb_test(TEST_FILES fast/BulkLoadingDestTeamFailureExhausted.toml)
  add_fdb_test(TEST_FILES slow/S3Client.toml)
  add_fdb_test(TEST_FILES slow/S3ClientWorkloadWithChaos.toml)
  add_fdb_test(TEST_FILES fast/CloggedSideband.toml)
  add_fdb_test(TEST_FILES fast/ConfigureLocked.toml)
  add_fdb_test(TEST_FILES fast/ConstrainedRandomSelector.toml)
  add_fdb_test(TEST_FILES fast/CycleAndLock.toml)
  add_fdb_test(TEST_FILES fast/CycleTest.toml)
  add_fdb_test(TEST_FILES fast/RocksdbNondeterministicTest.toml)
  add_fdb_test(TEST_FILES fast/DataLossRecovery.toml)
  add_fdb_test(TEST_FILES fast/DDPipelineSaturation.toml)
  add_fdb_test(TEST_FILES fast/FuzzApiCorrectness.toml)
  add_fdb_test(TEST_FILES fast/FuzzApiCorrectnessClean.toml)
  add_fdb_test(TEST_FILES fast/HTTPKeyValueStore.toml)
  add_fdb_test(TEST_FILES fast/IncrementalBackup.toml)
  add_fdb_test(TEST_FILES fast/IncrementTest.toml)
  add_fdb_test(TEST_FILES fast/InventoryTestAlmostReadOnly.toml)
  add_fdb_test(TEST_FILES fast/InventoryTestSomeWrites.toml)
  add_fdb_test(TEST_FILES fast/KRMCoalescingFragmentation.toml)
  add_fdb_test(TEST_FILES fast/LocalRatekeeper.toml)
  add_fdb_test(TEST_FILES fast/LongStackWriteDuringRead.toml)
  add_fdb_test(TEST_FILES fast/LowLatency.toml)
  add_fdb_test(TEST_FILES fast/MaxGrvQueueDelay.toml)
  add_fdb_test(TEST_FILES fast/MinimumThroughput.toml)

  # TODO: Fix failures and re-enable this test:
  add_fdb_test(TEST_FILES fast/LowLatencySingleClog.toml IGNORE)
  add_fdb_test(TEST_FILES fast/MemoryLifetime.toml)
  add_fdb_test(TEST_FILES fast/MoveKeysCycle.toml)
  add_fdb_test(TEST_FILES fast/MoveKeysStartOnly.toml)
  add_fdb_test(TEST_FILES fast/CheckMetadataEncodingForward.toml)
  add_fdb_test(TEST_FILES fast/CheckMetadataEncodingOldPath.toml)
  add_fdb_test(TEST_FILES fast/ShardEncodeRollback.toml)
  add_fdb_test(TEST_FILES fast/ShardEncodeRollbackConfig.toml)
  add_fdb_test(TEST_FILES fast/ShardEncodeForwardConfig.toml)
  add_fdb_test(TEST_FILES fast/MutationLogReaderCorrectness.toml)

  add_fdb_test(TEST_FILES fast/GetEstimatedRangeSize.toml)
  add_fdb_test(TEST_FILES fast/GetEstimatedRangeSizePaged.toml)
  add_fdb_test(TEST_FILES fast/GetMappedRange.toml)
  add_fdb_test(TEST_FILES fast/GetRangeStreamSelectorConflicts.toml)

  add_fdb_test(TEST_FILES fast/PerpetualWiggleStats.toml)
  add_fdb_test(TEST_FILES fast/PrivateEndpoints.toml)
  add_fdb_test(TEST_FILES fast/ProtocolVersion.toml)
  add_fdb_test(TEST_FILES fast/RandomSelector.toml)
  add_fdb_test(TEST_FILES fast/RandomUnitTests.toml)
  add_fdb_test(TEST_FILES fast/RangeLocking.toml)
  add_fdb_test(TEST_FILES fast/NativeCdcEndToEnd.toml)
  add_fdb_test(TEST_FILES fast/NativeCdcBuggify.toml)
  add_fdb_test(TEST_FILES fast/NativeCdcAssignmentPublication.toml)
  add_fdb_test(TEST_FILES fast/NativeCdcProxyRebalance.toml)
  add_fdb_test(TEST_FILES fast/NativeCdcProxyRebalanceAutomatic.toml)
  add_fdb_test(TEST_FILES fast/NativeCdcSharedTag.toml)
  add_fdb_test(TEST_FILES fast/NativeCdcThroughputRetagging.toml)
  add_fdb_test(TEST_FILES fast/NativeCdcInitialPlacement.toml)
  add_fdb_test(TEST_FILES fast/NativeCdcRetiredSharedTagSnapshot.toml)
  add_fdb_test(TEST_FILES fast/NativeCdcMemoryBound.toml)
  add_fdb_test(TEST_FILES fast/NativeCdcRetagCompatibility.toml)
  add_fdb_test(TEST_FILES fast/NativeCdcRetaggingMemoryBound.toml)
  add_fdb_test(TEST_FILES fast/NativeCdcReplyChunking.toml)
  add_fdb_test(TEST_FILES fast/NativeCdcMultipleRanges.toml)
  add_fdb_test(TEST_FILES fast/NativeCdcOrdered.toml)
  add_fdb_test(TEST_FILES fast/NativeCdcOrderedBufferBackpressure.toml)
  add_fdb_test(TEST_FILES fast/NativeCdcLargeVersionBatching.toml)
  add_fdb_test(TEST_FILES fast/NativeCdcOversizedPeek.toml)
  add_fdb_test(TEST_FILES fast/NativeCdcDurableAckScan.toml)
  add_fdb_test(TEST_FILES fast/NativeCdcRetiredRecovery.toml)
  add_fdb_test(TEST_FILES fast/NativeCdcRetiredRecoveryMultiRegion.toml)
  add_fdb_test(TEST_FILES fast/NativeCdcSatellite.toml)
  add_fdb_test(
    TEST_FILES fast/NativeCdcDisableRestart-1.toml
    fast/NativeCdcDisableRestart-2.toml)
  add_fdb_test(
    TEST_FILES fast/NativeCdcRetagDisableRestart-1.toml
    fast/NativeCdcRetagDisableRestart-2.toml)
  add_fdb_test(TEST_FILES fast/RangeLockCycle.toml)
  add_fdb_test(TEST_FILES fast/ReadHotDetectionCorrectness.toml IGNORE) # TODO re-enable once read hot detection is enabled.
  add_fdb_test(TEST_FILES fast/ReportConflictingKeys.toml)
  add_fdb_test(TEST_FILES fast/RESTUnit.toml IGNORE)
  add_fdb_test(TEST_FILES fast/RestoreDispatchRecovery.toml)
  add_fdb_test(TEST_FILES fast/RestoreWriterRecovery.toml)
  add_fdb_test(TEST_FILES fast/SelectorCorrectness.toml)
  add_fdb_test(TEST_FILES fast/SelectorCorrectnessExtremeOffsets.toml)
  add_fdb_test(TEST_FILES fast/ShardedRocksNondeterministicTest.toml)
  add_fdb_test(TEST_FILES fast/StaleCoordinatorProtocolMonitor.toml)
  add_fdb_test(TEST_FILES fast/StalePeerTest.toml)
  add_fdb_test(TEST_FILES fast/Sideband.toml)
  add_fdb_test(TEST_FILES fast/SidebandSingle.toml)
  add_fdb_test(TEST_FILES fast/SidebandWithStatus.toml)
  add_fdb_test(TEST_FILES fast/StatusDuringOutage.toml)
  add_fdb_test(TEST_FILES fast/Sim2ConnPeerClose.toml)
  add_fdb_test(TEST_FILES fast/SimpleAtomicAdd.toml)
  add_fdb_test(TEST_FILES fast/SpecialKeySpaceCorrectness.toml)
  add_fdb_test(TEST_FILES fast/SpecialKeySpaceRobustness.toml)
  add_fdb_test(TEST_FILES fast/StreamingRangeRead.toml)
  add_fdb_test(TEST_FILES fast/SwizzledRollbackSideband.toml)
  add_fdb_test(TEST_FILES fast/SystemRebootTestCycle.toml)
  add_fdb_test(TEST_FILES fast/TaskBucketCorrectness.toml)
  add_fdb_test(TEST_FILES fast/TimeKeeperCorrectness.toml)
  add_fdb_test(TEST_FILES fast/TriggerRecoveryLoop.toml)
  add_fdb_test(TEST_FILES fast/TxnStateStoreCycleTest.toml)
  add_fdb_test(TEST_FILES fast/TxnTimeout.toml)
  add_fdb_test(TEST_FILES fast/UDP.toml)
  add_fdb_test(TEST_FILES fast/Unreadable.toml)
  add_fdb_test(TEST_FILES fast/VersionStamp.toml)
  add_fdb_test(TEST_FILES fast/Watches.toml)
  add_fdb_test(TEST_FILES fast/WatchCommitTimeout.toml)
  add_fdb_test(TEST_FILES fast/WriteDuringRead.toml)
  add_fdb_test(TEST_FILES fast/WriteDuringReadClean.toml)
  add_fdb_test(TEST_FILES noSim/RandomUnitTests.toml IGNORE)

  if (MULTIREGION_TEST)
    # ValidateStorage depends on WITH_ROCKSDB
    add_fdb_test(TEST_FILES slow/DiskFailureCycle.toml)
    add_fdb_test(TEST_FILES rare/FailoverWithSSLag.toml)
    add_fdb_test(TEST_FILES rare/DcLag.toml)
    add_fdb_test(TEST_FILES slow/GcGenerations.toml)
    add_fdb_test(TEST_FILES fast/KillRegionCycle.toml)
    add_fdb_test(TEST_FILES fast/KillRegionCycleLeaderMonitor.toml)
    add_fdb_test(TEST_FILES rare/ClogRemoteTLog.toml)
  endif()

  if(WITH_ROCKSDB)
    if(MULTIREGION_TEST)
      add_fdb_test(TEST_FILES fast/ValidateStorage.toml)
    endif()
    add_fdb_test(TEST_FILES noSim/KeyValueStoreRocksDBTest.toml UNIT)
    add_fdb_test(TEST_FILES noSim/ShardedRocksDBTest.toml UNIT)
    add_fdb_test(TEST_FILES noSim/ShardedRocksDBCheckpointDeterminism.toml UNIT)
    # TODO: Enable noSim/ShardedRocksDBCheckpointTest.toml once the crash issue is fixed
    add_fdb_test(TEST_FILES noSim/ShardedRocksDBCheckpointTest.toml IGNORE)
    if (USE_VALGRIND)
      add_fdb_test(TEST_FILES noSim/PerfShardedRocksDBTest.toml IGNORE)
    else()
      add_fdb_test(TEST_FILES noSim/PerfShardedRocksDBTest.toml UNIT)
    endif()
    add_fdb_test(TEST_FILES fast/PhysicalShardMove.toml IGNORE)
    add_fdb_test(TEST_FILES fast/StorageServerCheckpointRestore.toml IGNORE)

    add_fdb_test(TEST_FILES rare/PerpetualWiggleStorageMigration.toml)
  else()
    add_fdb_test(TEST_FILES fast/ValidateStorage.toml IGNORE)
    add_fdb_test(TEST_FILES noSim/KeyValueStoreRocksDBTest.toml IGNORE)
    add_fdb_test(TEST_FILES noSim/ShardedRocksDBTest.toml IGNORE)
    add_fdb_test(TEST_FILES noSim/ShardedRocksDBCheckpointDeterminism.toml IGNORE)
    add_fdb_test(TEST_FILES noSim/ShardedRocksDBCheckpointTest.toml IGNORE)
    add_fdb_test(TEST_FILES noSim/PerfShardedRocksDBTest.toml IGNORE)
    add_fdb_test(TEST_FILES fast/PhysicalShardMove.toml IGNORE)
    add_fdb_test(TEST_FILES fast/StorageServerCheckpointRestore.toml IGNORE)
    add_fdb_test(TEST_FILES rare/PerpetualWiggleStorageMigration.toml IGNORE)

  endif()

  add_fdb_test(TEST_FILES rare/CheckRelocation.toml)
  add_fdb_test(TEST_FILES rare/ClogTlog.toml)
  add_fdb_test(TEST_FILES rare/ClogUnclog.toml)
  add_fdb_test(TEST_FILES rare/CloggedCycleWithKills.toml)
  add_fdb_test(TEST_FILES rare/ConflictRangeCheck.toml)
  add_fdb_test(TEST_FILES rare/ConflictRangeRYOWCheck.toml)
  add_fdb_test(TEST_FILES rare/CycleRollbackClogged.toml)
  add_fdb_test(TEST_FILES rare/CycleWithKills.toml)
  add_fdb_test(TEST_FILES rare/CycleWithDeadHall.toml)
  add_fdb_test(TEST_FILES rare/DataDistributionMetrics.toml)
  add_fdb_test(TEST_FILES rare/HighContentionPrefixAllocator.toml)
  add_fdb_test(TEST_FILES rare/InventoryTestHeavyWrites.toml)
  add_fdb_test(TEST_FILES rare/LargeApiCorrectness.toml)
  add_fdb_test(TEST_FILES rare/LargeApiCorrectnessStatus.toml)
  add_fdb_test(TEST_FILES rare/RYWDisable.toml)
  add_fdb_test(TEST_FILES rare/RandomReadWriteTest.toml)
  add_fdb_test(TEST_FILES rare/ReadSkewReadWrite.toml)
  add_fdb_test(TEST_FILES rare/RestoreMultiRanges.toml)
  add_fdb_test(TEST_FILES rare/SpecificUnitTests.toml)
  add_fdb_test(TEST_FILES rare/SwizzledLargeApiCorrectness.toml)
  add_fdb_test(TEST_FILES rare/RedwoodCorrectnessBTree.toml)
  add_fdb_test(TEST_FILES rare/RedwoodDeltaTree.toml)
  add_fdb_test(TEST_FILES rare/Throttling.toml)
  add_fdb_test(TEST_FILES rare/TransactionCost.toml)
  add_fdb_test(TEST_FILES rare/TransactionTagApiCorrectness.toml)
  add_fdb_test(TEST_FILES rare/TransactionTagSwizzledApiCorrectness.toml)
  add_fdb_test(TEST_FILES rare/WriteTagThrottling.toml)
  add_fdb_test(TEST_FILES rare/AllSimUnitTests.toml IGNORE)
  add_fdb_test(TEST_FILES rare/StatusBuilderPerf.toml)
  add_fdb_test(TEST_FILES rare/TLogVersionMessagesOverheadFactor.toml)

  # This two-binary test needs an established 7.4.3 backup. Random restart
  # timing can stop during the initial snapshot, which tests worker recovery.
  set(partitioned_upgrade "${CMAKE_CURRENT_SOURCE_DIR}/upgrade/partitioned_backup")
  list(REMOVE_ITEM fdb_test_files "${partitioned_upgrade}/start.toml" "${partitioned_upgrade}/check.toml")
  if (RESTART_TEST AND ENABLE_SIMULATION_TESTS)
    add_test(NAME upgrade/LegacyPartitionedBackup
      COMMAND ${Python3_EXECUTABLE} "${partitioned_upgrade}/run.py"
        "${OLD_FDBSERVER_BINARY}" $<TARGET_FILE:fdbserver>)
    set_tests_properties(upgrade/LegacyPartitionedBackup PROPERTIES SKIP_RETURN_CODE 77 TIMEOUT 600)
  endif()

  if (RESTART_TEST)
    add_fdb_test(
      TEST_FILES restarting/from_7.2.0_until_7.3.0/ConfigureTestRestart-1.toml
      restarting/from_7.2.0_until_7.3.0/ConfigureTestRestart-2.toml)
    add_fdb_test(
      TEST_FILES restarting/from_7.2.0_until_7.3.0/ConfigureStorageMigrationTestRestart-1.toml
      restarting/from_7.2.0_until_7.3.0/ConfigureStorageMigrationTestRestart-2.toml)
      add_fdb_test(
        TEST_FILES restarting/from_7.2.0_until_7.3.0/DrUpgradeRestart-1.toml
        restarting/from_7.2.0_until_7.3.0/DrUpgradeRestart-2.toml)
    add_fdb_test(
      TEST_FILES restarting/from_7.2.4_until_7.3.0/UpgradeAndBackupRestore-1.toml
      restarting/from_7.2.4_until_7.3.0/UpgradeAndBackupRestore-2.toml)
    add_fdb_test(
      TEST_FILES restarting/from_7.3.0/ConfigureTestRestart-1.toml
      restarting/from_7.3.0/ConfigureTestRestart-2.toml)
    add_fdb_test(
      TEST_FILES restarting/from_7.3.0/ConfigureStorageMigrationTestRestart-1.toml
      restarting/from_7.3.0/ConfigureStorageMigrationTestRestart-2.toml)
      add_fdb_test(
      TEST_FILES restarting/from_7.3.0/DrUpgradeRestart-1.toml
      restarting/from_7.3.0/DrUpgradeRestart-2.toml)
    add_fdb_test(
      TEST_FILES restarting/from_7.3.0/UpgradeAndBackupRestore-1.toml
      restarting/from_7.3.0/UpgradeAndBackupRestore-2.toml)
    add_fdb_test(
      TEST_FILES restarting/from_7.3.0/VersionVectorDisableRestart-1.toml
      restarting/from_7.3.0/VersionVectorDisableRestart-2.toml IGNORE)
    add_fdb_test(
      TEST_FILES restarting/from_7.3.0/VersionVectorEnableRestart-1.toml
      restarting/from_7.3.0/VersionVectorEnableRestart-2.toml IGNORE)
    add_fdb_test(
      TEST_FILES restarting/from_7.3.0_until_7.4.0/SnapCycleRestart-1.toml
      restarting/from_7.3.0_until_7.4.0/SnapCycleRestart-2.toml)
    add_fdb_test(
      TEST_FILES restarting/from_7.3.0_until_7.4.0/SnapTestAttrition-1.toml
      restarting/from_7.3.0_until_7.4.0/SnapTestAttrition-2.toml)
    add_fdb_test(
      TEST_FILES restarting/from_7.3.0_until_7.4.0/SnapTestSimpleRestart-1.toml
      restarting/from_7.3.0_until_7.4.0/SnapTestSimpleRestart-2.toml)
    add_fdb_test(
      TEST_FILES restarting/from_7.3.0_until_7.4.0/SnapTestRestart-1.toml
      restarting/from_7.3.0_until_7.4.0/SnapTestRestart-2.toml)
    # 7.4.7 removed idle pops and their persisted watermark. Only earlier
    # releases can create the legacy recovery state this pair exercises.
    add_fdb_test(
      TEST_FILES restarting/from_7.4.0_until_7.4.7/LegacyBackupWorkerRecovery-1.toml
      restarting/from_7.4.0_until_7.4.7/LegacyBackupWorkerRecovery-2.toml)
    if (ENABLE_SIMULATION_TESTS)
      add_test(NAME upgrade/LegacyBackupWorkerRecovery
        COMMAND ${Python3_EXECUTABLE} "${CMAKE_CURRENT_SOURCE_DIR}/upgrade/legacy_backup_worker/run.py"
          "${OLD_FDBSERVER_BINARY}" $<TARGET_FILE:fdbserver>)
      set_tests_properties(upgrade/LegacyBackupWorkerRecovery PROPERTIES SKIP_RETURN_CODE 77 TIMEOUT 600)
    endif()
    add_fdb_test(
      TEST_FILES restarting/from_7.4.0/SnapCycleRestart-1.toml
      restarting/from_7.4.0/SnapCycleRestart-2.toml)
    add_fdb_test(
      TEST_FILES restarting/from_7.4.0/SnapTestAttrition-1.toml
      restarting/from_7.4.0/SnapTestAttrition-2.toml)
    add_fdb_test(
      TEST_FILES restarting/from_7.4.0/SnapTestSimpleRestart-1.toml
      restarting/from_7.4.0/SnapTestSimpleRestart-2.toml)
    add_fdb_test(
      TEST_FILES restarting/from_7.4.0/SnapTestRestart-1.toml
      restarting/from_7.4.0/SnapTestRestart-2.toml)
    add_fdb_test(
      TEST_FILES restarting/from_8.0.0/ConfigureTestRestart-1.toml
      restarting/from_8.0.0/ConfigureTestRestart-2.toml)
    add_fdb_test(
      TEST_FILES restarting/from_8.0.0/ConfigureStorageMigrationTestRestart-1.toml
      restarting/from_8.0.0/ConfigureStorageMigrationTestRestart-2.toml)
    add_fdb_test(
      TEST_FILES restarting/from_8.0.0/DrUpgradeRestart-1.toml
      restarting/from_8.0.0/DrUpgradeRestart-2.toml)
    add_fdb_test(
      TEST_FILES restarting/from_8.0.0/UpgradeAndBackupRestore-1.toml
      restarting/from_8.0.0/UpgradeAndBackupRestore-2.toml)
    add_fdb_test(
      TEST_FILES restarting/from_8.0.0/StorefrontTestRestart-1.toml
      restarting/from_8.0.0/StorefrontTestRestart-2.toml)
    add_fdb_test(
      TEST_FILES restarting/from_7.3.49/ClientMetricRestart-1.toml
      restarting/from_7.3.49/ClientMetricRestart-2.toml)
    add_fdb_test(
      TEST_FILES restarting/from_7.3.5_until_7.3.29/ClientTransactionProfilingCorrectness-1.toml
      restarting/from_7.3.5_until_7.3.29/ClientTransactionProfilingCorrectness-2.toml)
    add_fdb_test(
      TEST_FILES restarting/from_7.3.29/ClientTransactionProfilingCorrectness-1.toml
      restarting/from_7.3.29/ClientTransactionProfilingCorrectness-2.toml)
    add_fdb_test(
      TEST_FILES restarting/from_7.3.5_until_7.3.29/CycleTestRestart-1.toml
      restarting/from_7.3.5_until_7.3.29/CycleTestRestart-2.toml)
    add_fdb_test(
      TEST_FILES restarting/from_7.3.29/CycleTestRestart-1.toml
      restarting/from_7.3.29/CycleTestRestart-2.toml)
    add_fdb_test(
      TEST_FILES restarting/from_7.3.0/StorefrontTestRestart-1.toml
      restarting/from_7.3.0/StorefrontTestRestart-2.toml)
    add_fdb_test(
      TEST_FILES restarting/to_8.0.1/ConfigureStorageMigrationTestRestart-1.toml
      restarting/to_8.0.1/ConfigureStorageMigrationTestRestart-2.toml)
    add_fdb_test(
      TEST_FILES restarting/to_8.0.1/CycleTestRestart-1.toml
      restarting/to_8.0.1/CycleTestRestart-2.toml)
    add_fdb_test(
      TEST_FILES restarting/to_9.0.0/ConfigureStorageMigrationTestRestart-1.toml
      restarting/to_9.0.0/ConfigureStorageMigrationTestRestart-2.toml)
    add_fdb_test(
      TEST_FILES restarting/to_9.0.0/CycleTestRestart-1.toml
      restarting/to_9.0.0/CycleTestRestart-2.toml)
  endif()

  add_fdb_test(TEST_FILES slow/ApiCorrectness.toml)
  add_fdb_test(TEST_FILES slow/ApiCorrectnessAtomicRestore.toml)
  add_fdb_test(TEST_FILES slow/ApiCorrectnessSwitchover.toml)
  add_fdb_test(TEST_FILES slow/ApiCorrectnessWithConsistencyCheck.toml)
  add_fdb_test(TEST_FILES slow/BackupAndRestore.toml)

  add_fdb_test(TEST_FILES slow/BackupCorrectnessPartitioned.toml)
  add_fdb_test(TEST_FILES slow/BackupLogGapPartitioned.toml)
  add_fdb_test(TEST_FILES slow/BackupNewAndOldRestore.toml)
  add_fdb_test(TEST_FILES slow/BackupOldAndNewRestore.toml)
  add_fdb_test(TEST_FILES slow/ClogWithRollbacks.toml)
  add_fdb_test(TEST_FILES slow/CloggedCycleTest.toml)
  add_fdb_test(TEST_FILES slow/CloggedStorefront.toml)
  add_fdb_test(TEST_FILES slow/CommitBug.toml)
  add_fdb_test(TEST_FILES slow/ConfigureTest.toml)
  add_fdb_test(TEST_FILES slow/ConfigureStorageMigrationTest.toml)
  add_fdb_test(TEST_FILES slow/CycleRollbackPlain.toml)
  add_fdb_test(TEST_FILES slow/DDBalanceAndRemove.toml)
  add_fdb_test(TEST_FILES slow/DDBalanceAndRemoveStatus.toml)
  add_fdb_test(TEST_FILES slow/DifferentClustersSameRV.toml)
  add_fdb_test(TEST_FILES slow/ExcludeIncludeStorageServers.toml)
  add_fdb_test(TEST_FILES slow/FastTriggeredWatches.toml)
  add_fdb_test(TEST_FILES slow/LongRunning.toml LONG_RUNNING)
  add_fdb_test(TEST_FILES slow/LowLatencyWithFailures.toml)
  add_fdb_test(TEST_FILES slow/MoveKeysClean.toml)
  add_fdb_test(TEST_FILES slow/MoveKeysSideband.toml)
  add_fdb_test(TEST_FILES slow/RyowCorrectness.toml)
  add_fdb_test(TEST_FILES slow/Serializability.toml)
  add_fdb_test(TEST_FILES slow/SharedBackupCorrectness.toml)
  add_fdb_test(TEST_FILES slow/SharedBackupToDBCorrectness.toml)
  add_fdb_test(TEST_FILES slow/SharedDefaultBackupCorrectness.toml)
  add_fdb_test(TEST_FILES slow/StorefrontTest.toml)
  add_fdb_test(TEST_FILES slow/SwizzledApiCorrectness.toml)
  add_fdb_test(TEST_FILES slow/SwizzledCycleTest.toml)
  add_fdb_test(TEST_FILES slow/SwizzledDdBalance.toml)
  add_fdb_test(TEST_FILES slow/SwizzledRollbackTimeLapse.toml)
  add_fdb_test(TEST_FILES slow/SwizzledRollbackTimeLapseIncrement.toml)
  add_fdb_test(TEST_FILES slow/VersionStampBackupToDB.toml)
  add_fdb_test(TEST_FILES slow/VersionStampSwitchover.toml)
  add_fdb_test(TEST_FILES slow/WriteDuringReadAtomicRestore.toml)
  add_fdb_test(TEST_FILES slow/WriteDuringReadSwitchover.toml)
  add_fdb_test(TEST_FILES slow/ddbalance.toml)
  add_fdb_test(TEST_FILES negative/ResolverIgnoreTooOld.toml)
  add_fdb_test(TEST_FILES negative/ResolverIgnoreReads.toml)
  add_fdb_test(TEST_FILES negative/ResolverIgnoreWrites.toml)
  add_fdb_test(TEST_FILES negative/StorageCorruption.toml)

# Note that status tests are not deterministic.
  add_fdb_test(TEST_FILES status/invalid_proc_addresses.txt)
  add_fdb_test(TEST_FILES status/local_6_machine_no_replicas_remain.txt)
  add_fdb_test(TEST_FILES status/separate_1_of_3_coordinators_remain.txt)
  add_fdb_test(TEST_FILES status/separate_2_of_3_coordinators_remain.txt)
  add_fdb_test(TEST_FILES status/separate_cannot_write_cluster_file.txt)
  add_fdb_test(TEST_FILES status/separate_idle.txt)
  add_fdb_test(TEST_FILES status/separate_initializing.txt)
  add_fdb_test(TEST_FILES status/separate_no_coordinators.txt)
  add_fdb_test(TEST_FILES status/separate_no_database.txt)
  add_fdb_test(TEST_FILES status/separate_no_servers.txt)
  add_fdb_test(TEST_FILES status/separate_not_enough_servers.txt)
  add_fdb_test(TEST_FILES status/single_process_too_many_config_params.txt)

  if(NOT OPEN_FOR_IDE)
    add_test(
      NAME command_line_argument_test
      COMMAND ${Python3_EXECUTABLE} ${CMAKE_SOURCE_DIR}/tests/argument_parsing/test_argument_parsing.py ${CMAKE_BINARY_DIR}
    )
    set_tests_properties(command_line_argument_test PROPERTIES ENVIRONMENT "FDB_CLUSTER_FILE=${CMAKE_BINARY_DIR}/fdb.cluster")
  endif()

  verify_testing()

  if(NOT OPEN_FOR_IDE AND NOT WIN32)
    create_correctness_package()

    if(USE_VALGRIND)
      create_valgrind_correctness_package()
    endif()

    if(ENABLE_LONG_RUNNING_TESTS)
      create_long_running_correctness_package()
    endif()
  endif()

else()
  message(WARNING "Python not found, won't configure ctest")
endif()
