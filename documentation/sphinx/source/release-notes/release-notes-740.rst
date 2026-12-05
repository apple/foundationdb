.. _release-notes:

#############
Release Notes
#############

============  =======  ========================
FoundationDB  RocksDB  Can Downgrade FDB
============  =======  ========================
7.3.40+       8.11.4   YES
7.4.0         9.7.3    NO
7.4.6         8.11.5   TO 7.4.0 - 7.4.5
7.4.7         8.11.4   TO 7.3.x
7.4.9         8.11.4   TO 7.3.x, 7.4.7, 7.4.8
7.4.10        8.11.5   TO 7.4.0 - 7.4.6
7.4.11        8.11.4   TO 7.3.x, 7.4.7 - 7.4.9
8.0.0         11.1.2   TO 7.4.10, 7.4.0 - 7.4.6
============  =======  ========================

See also :ref:`note about encrypted backups <enc-backup-stable>` in release 7.4.7 below.

7.4.11
======

AVX enabled release.

* Reverted to RocksDB 8.11.4, undoing the RocksDB 8.11.5 disk format update from FoundationDB 7.4.10. RocksDB 8.11.4 cannot read data written in the 8.11.5 format, so clusters using a RocksDB storage engine that have run FoundationDB 7.4.10 cannot upgrade to this release. `(PR #14738) <https://github.com/apple/foundationdb/pull/14738>`_
* Fixed ``Tuple::getInt`` rejecting a complete integer that is followed by 128 or more bytes in the tuple, which failed with ``internal_error``. A file restore hit this when decoding its list of backup files and could not make progress. `(PR #14734) <https://github.com/apple/foundationdb/pull/14734>`_
* The commit proxy's admission control for key-location requests (``KEY_LOCATION_MAX_QUEUE_SIZE``) now applies to all of them. Before, every client request was exempt, so after a cluster bounce the key-location requests from all clients could saturate commit proxy CPU on a large, busy cluster and leave it in a metastable state. Rejected requests get ``commit_proxy_memory_limit_exceeded``, which clients retry. `(PR #14693) <https://github.com/apple/foundationdb/pull/14693>`_
* Fixed a client memory leak when setting watches on many distinct keys. Watch reference-count entries are now removed once no watch uses them. `(PR #14523) <https://github.com/apple/foundationdb/pull/14523>`_
* Added opt-in changes that speed up cluster recovery with mTLS, each behind a new knob that is off by default: TLS handshakes on non-blocking worker threads (``TLS_HANDSHAKE_NONBLOCKING_WORKERS``), not counting TLS handshake timeouts and disconnects toward throttling (``TLS_THROTTLE_IGNORE_TIMEOUTS_AND_DISCONNECTS``), not counting TLS handshake overload or cancelled connection attempts as connect failures (``TLS_HANDSHAKE_TIMEOUT_IS_NOT_CONNECT_FAILURE``, ``CANCELLED_CONNECT_IS_NOT_CONNECT_FAILURE``), spreading out client reconnects after a cluster restart (``CLIENT_SKIP_AVAILABLE_PEER_PROBE``, ``CLIENT_FAILED_PEER_PROBE_JITTER``), and learning the leader during the candidacy delay (``MONITOR_LEADER_DURING_CANDIDACY_DELAY``). `(PR #14578) <https://github.com/apple/foundationdb/pull/14578>`_
* Added the ``overwrite_via_delete`` (or ``ovd``) blobstore URL parameter for backups. With ``ovd=1``, when the blobstore rejects replacing an object with HTTP status 412 (as a proxy in front of S3 can do when the new content differs), the metadata files under ``properties/`` that a backup rewrites in place are deleted and written again. Any other rejected overwrite fails with the new error ``http_precondition_failed`` (1534). Defaults to 0, which keeps the previous behavior. `(PR #14705) <https://github.com/apple/foundationdb/pull/14705>`_
* Added the ``round_robin_connect`` (or ``rrc``) blobstore URL parameter. With ``rrc=1``, new blob store connections cycle through the addresses the endpoint hostname resolves to instead of picking one at random, so a backup's few connections are spread across backends such as the pods behind a Kubernetes headless Service. DNS is still resolved for every new connection. Defaults to 0, and has no effect when connecting through an HTTP proxy. `(PR #14704) <https://github.com/apple/foundationdb/pull/14704>`_
* Updated ``fdb-kubernetes-monitor``: it retries loading its configuration while the ``fdbserver`` binary is missing, empty or not executable, can be configured to always use the shared binaries (useful for compatible version upgrades without recreating pods), and exposes the staged and running ``fdbserver`` versions in a pod annotation for the operator. Its Go toolchain and dependencies now match ``main``. `(PR #14555) <https://github.com/apple/foundationdb/pull/14555>`_

7.4.10
======

AVX enabled release.

* Update to RocksDB 8.11.5 again. This contains a disk format change (originally made in RocksDB 9.0) such that it cannot be downgraded back to RocksDB 8.11.4 or lower, and no other changes. This new disk format is fully forwards and backwards compatible with RocksDB 9+ (for how FDB uses it). Note that RocksDB-9.7.3 was used in FoundationDB-7.4.0, downgraded to RocksDB-8.11.5 in FoundationDB-7.4.6, and then to RocksDB-8.11.4 in FoundationDB-7.4.7. All 7.4 releases before FoundationDB-7.4.7 were considered pre-stable-release, apologies for the confusion. `(PR #14042) <https://github.com/apple/foundationdb/pull/14042>`_, `(PR #14554) <https://github.com/apple/foundationdb/pull/14554>`_

If you use the RocksDB storage engine, and care about the possibility of rolling-back a deployment, this FoundationDB release is meant to be useful as a step to the new RocksDB disk format. Once you have upgraded to FDB 7.4.9 and have confidence in that version, this FDB 7.4.10 release should have identical behavior in all respects, but cannot be downgraded back.

7.4.9
=====

AVX enabled release.

* Rejected file and object names that are absolute or contain a ``..`` component in places where a name is joined onto a base directory: local directory backup containers, backup file listing, S3 copy-down, bulk load job and task manifests, the profiler output file, and SST file names in fetched checkpoints. `(PR #14334) <https://github.com/apple/foundationdb/pull/14334>`_, `(PR #14433) <https://github.com/apple/foundationdb/pull/14433>`_
* On rhel9 based distros, avoid linking GLIBC_2.35 symbols. This fixes compatibility with RHEL 9.6 (and equivalent), and other linux distributions with glibc-2.34 (which lack some symbol backports added in RHEL 9.7). This issue affected FoundationDB 7.4.7 and 7.4.8. `(PR #14274) <https://github.com/apple/foundationdb/pull/14274>`_
* Fixed a client crash (SIGSEGV) when opening a tenant on a database whose cluster file could not be used (missing, or not a valid connection string). Operations on the tenant now fail with the database's error instead. `(PR #14308) <https://github.com/apple/foundationdb/pull/14308>`_
* Fixed clients hanging, with every transaction timing out (error 1031) under the multi-version client, when the connection string still listed a coordinator hostname that no longer resolves in DNS. The client's protocol version check kept retrying that hostname instead of following the switch to a working coordinator. `(PR #14338) <https://github.com/apple/foundationdb/pull/14338>`_
* Fixed global configuration permanently missing the latest committed update after a protocol upgrade, when a refresh accepted an older cached GRV proxy snapshot. `(PR #14363) <https://github.com/apple/foundationdb/pull/14363>`_
* Fixed data distribution picking its primary DC from the highest-priority configured region instead of the active master's DC, which after a region failover made it treat the old primary region as active. `(PR #14387) <https://github.com/apple/foundationdb/pull/14387>`_
* Fixed a memory leak in fdbmonitor on Linux each time a watched configuration file symlink is re-resolved. `(PR #14379) <https://github.com/apple/foundationdb/pull/14379>`_
* Fixed ``can_clean_bounce`` always being false in ``status json``. `(PR #14272) <https://github.com/apple/foundationdb/pull/14272>`_
* Fixed storage server ``finished_queries`` drifting below ``total_queries`` when a read was cancelled or failed, which made ``query_queue_max`` in status json grow permanently. `(PR #13908) <https://github.com/apple/foundationdb/pull/13908>`_
* Fixed one backup with a missing or invalid container URL dropping every backup from the backup layer status in ``status json`` (``layers.backup``). The other backups are still reported, and the failing one gets an ``error`` field. `(PR #14491) <https://github.com/apple/foundationdb/pull/14491>`_
* Mutation log tasks of a backup whose snapshot has finished now run ahead of other backups' initial snapshot tasks, so a new backup's first snapshot no longer starves other backups' logs and increases their backup lag. This raises the ``TASKBUCKET_MAX_PRIORITY`` client knob default from 1 to 2. Backup agents older than 7.4.9 only run tasks up to priority 1, so keep at least one 7.4.9 or newer backup agent running for backups that ran under 7.4.9. `(PR #14390) <https://github.com/apple/foundationdb/pull/14390>`_
* Added per-URL blobstore parameters for backups: ``server_side_encryption`` (or ``sse``) overrides the ``BLOBSTORE_ENCRYPTION_TYPE`` knob (``sse=none`` sends no server-side encryption header), ``proxy`` overrides the ``--proxy`` option and proxy environment variables (``proxy=none`` connects directly), and ``aws_v4_header`` (or ``v4``) overrides the ``HTTP_REQUEST_AWS_V4_HEADER`` knob. The URL is saved with the backup, so each backup on a cluster can use its own values. `(PR #14420) <https://github.com/apple/foundationdb/pull/14420>`_, `(PR #14471) <https://github.com/apple/foundationdb/pull/14471>`_
* ``fdbbackup status`` now shows the backup's mutation log type (``default`` or ``partitioned-log-experimental``). The same value is in ``fdbbackup status --json`` (``MutationLogType``), in ``status json`` on each backup tag under ``layers.backup`` (``mutation_log_type``), and in ``fdbrestore status`` (``Mutation Log Type:``). `(PR #14335) <https://github.com/apple/foundationdb/pull/14335>`_
* Added a bounded-time rollback for shard-encoded location metadata (``SHARD_ENCODE_LOCATION_METADATA``). New ``configure`` options ``shard_metadata_format={original|encoded}`` and ``shard_metadata_migration={enabled|disabled}`` (default ``disabled``) let data distribution actively rewrite shard-encoded metadata back to the original format when it starts, so the binary can be downgraded (moving to ``encoded`` still happens through normal data moves), and ``audit_storage metadata_encoding`` in fdbcli reports the encoding state of the cluster. Nothing changes until an operator sets these options. `(PR #13965) <https://github.com/apple/foundationdb/pull/13965>`_
* Bulk dump now picks its target DC from the region configuration: the primary region by default, or the remote region when the new ``DD_BULKDUMP_USE_REMOTE_REGION`` knob is set and the cluster has more than one usable region. Previously the target was decided by the lexicographic order of DC ids. `(PR #14276) <https://github.com/apple/foundationdb/pull/14276>`_, `(PR #14385) <https://github.com/apple/foundationdb/pull/14385>`_
* Added opt-in audit logging to fdbcli. With ``--audit-log`` (or ``FDB_CLI_AUDIT_LOG_ENABLE``), every key returned by ``get``, ``getrange``, ``getrangekeys`` and ``getall`` is logged as an ``FdbCliAudit`` trace event. ``--audit-log-values`` (``none``, ``system`` or ``all``, default ``system``) picks which values are logged. Audit events go to their own ``trace_audit.*`` files, in the ``FDB_CLI_AUDIT_LOG_ENABLE`` value or ``--audit-log-dir`` if set, else next to the trace files, else the current directory. `(PR #14485) <https://github.com/apple/foundationdb/pull/14485>`_
* Added opt-in JSON audit logging to ``transaction_profiling_analyzer.py``. With ``--audit-log`` (or ``FDB_TRANSACTION_PROFILER_AUDIT_LOG_ENABLE``), every key, range and mutation it prints is appended to ``transaction_profiling_analyzer_audit.json``, in the ``FDB_TRANSACTION_PROFILER_AUDIT_LOG_ENABLE`` value or ``--audit-log-dir`` if set, else the ``FDB_NETWORK_OPTION_TRACE_ENABLE`` directory, else the current directory. `(PR #14485) <https://github.com/apple/foundationdb/pull/14485>`_

7.4.8
=====

AVX enabled release.

* Reconciled uncertain S3 multipart upload completions: a 200 response that embeds an error is now treated as a failure, and a completion that returns NoSuchUpload or a transport error is verified against the committed object with a HEAD request before being reported as successful. `(PR #14089) <https://github.com/apple/foundationdb/pull/14089>`_, `(PR #14093) <https://github.com/apple/foundationdb/pull/14093>`_
* Fixed RPM build-id link conflicts that prevented installing versioned client packages alongside the main client package. `(PR #14103) <https://github.com/apple/foundationdb/pull/14103>`_
* Changed debug level to "-g1" and enabled compression for "\*.debug" release artifacts, to make them much smaller. Also changed to include the main executable in the "\*.debug" release artifact so it can optionally be run directly, on its own. `(PR #14103) <https://github.com/apple/foundationdb/pull/14103>`_, `(PR #14131) <https://github.com/apple/foundationdb/pull/14131>`_

7.4.7
=====

AVX enabled release.

* Avoided restarting transaction-system recovery when an old-epoch backup worker fails. `(PR #13939) <https://github.com/apple/foundationdb/pull/13939>`_
* Moved ``waitForShardReady`` outside the transaction used to finish data moves, preventing slow destination servers from exhausting the transaction lifetime and stalling data distribution. `(PR #13642) <https://github.com/apple/foundationdb/pull/13642>`_
* Fixed a use-after-free when cancelling S3 backup file copies. `(PR #13916) <https://github.com/apple/foundationdb/pull/13916>`_
* Fixed server knob overrides being silently skipped when a knob name is shared with client knobs. `(PR #13932) <https://github.com/apple/foundationdb/pull/13932>`_
* Added opt-in eviction of stale client connections to failed storage servers and proxies. `(PR #13912) <https://github.com/apple/foundationdb/pull/13912>`_
* Disabled data distribution global admission control by default. `(PR #13917) <https://github.com/apple/foundationdb/pull/13917>`_
* Fixed crashes and incorrect behavior in snapshot options, cancelled file reads, data distribution shutdown, and TLog minimum popped-version tracking. `(PR #13871) <https://github.com/apple/foundationdb/pull/13871>`_
* Fixed an incorrect shard assignment after an excluded server failed. `(PR #13869) <https://github.com/apple/foundationdb/pull/13869>`_
* Added a retry limit for repeated ``startMoveKeys`` failures to prevent infinite retries. `(PR #13782) <https://github.com/apple/foundationdb/pull/13782>`_
* Fixed exclusion tracking for data distribution. `(PR #13766) <https://github.com/apple/foundationdb/pull/13766>`_
* Fixed read and write overflow handling for snapshot manifests larger than 2 GB. `(PR #13820) <https://github.com/apple/foundationdb/pull/13820>`_
* Added GCM authentication tags to encrypted backup files and fixed encrypted restore block-size initialization. `(PR #13777) <https://github.com/apple/foundationdb/pull/13777>`_
* Dropped stale backup workers during recovery. `(PR #13655) <https://github.com/apple/foundationdb/pull/13655>`_
* Fixed successful automatic-idempotency replays not populating the committed version. `(PR #13294) <https://github.com/apple/foundationdb/pull/13294>`_
* Fixed read-ahead cache reads extending past the end of small or final blocks. `(PR #13292) <https://github.com/apple/foundationdb/pull/13292>`_
* Improved RocksDB memory accounting by charging write buffers and selected memory usage to the block cache. `(PR #13371) <https://github.com/apple/foundationdb/pull/13371>`_, `(PR #13346) <https://github.com/apple/foundationdb/pull/13346>`_
* Improved data distribution relocation backoff and admission control to reduce retry contention and pipeline pressure. `(PR #13145) <https://github.com/apple/foundationdb/pull/13145>`_, `(PR #13280) <https://github.com/apple/foundationdb/pull/13280>`_
* Added mutation-log-type configuration for backups. `(PR #13127) <https://github.com/apple/foundationdb/pull/13127>`_
* Fixed encrypted restore failures, including a ``platform_error`` crash. `(PR #13118) <https://github.com/apple/foundationdb/pull/13118>`_
* Made cluster status requests asynchronous so status retrieval can return before the timeout. `(PR #13099) <https://github.com/apple/foundationdb/pull/13099>`_
* Hardened S3 error handling for non-XML and HTTP 4xx responses. `(PR #12996) <https://github.com/apple/foundationdb/pull/12996>`_, `(PR #13021) <https://github.com/apple/foundationdb/pull/13021>`_
* Fixed ``minRestorableVersion`` and ``maxRestorableVersion`` updates when mutation logs are missing. `(PR #12710) <https://github.com/apple/foundationdb/pull/12710>`_
* Restricted ``backup_worker_enabled`` configuration through ``fdbcli``. `(PR #12711) <https://github.com/apple/foundationdb/pull/12711>`_
* Enabled TLS hostname validation against certificate CN and SAN values. `(PR #12730) <https://github.com/apple/foundationdb/pull/12730>`_
* Downgraded RocksDB to 8.11.4. `(PR #13830) <https://github.com/apple/foundationdb/pull/13830>`_

.. _enc-backup-stable:

Encrypted Backups are production-ready starting with 7.4.7. Encrypted backups created with earlier versions are not compatible with 7.4.7+ and cannot be restored due to a format change. If using this feature, create a new encrypted backup with 7.4.7+.

7.4.6
=====

AVX enabled release.

* Fixed a restore stuck bug where readLogData() errors were not propagated correctly. `(PR #12433) <https://github.com/apple/foundationdb/pull/12433>`_
* Fixed FdbDecode memory issues. `(PR #12495) <https://github.com/apple/foundationdb/pull/12495>`_
* Fixed decode range file keys and values interpretation bug. `(PR #12420) <https://github.com/apple/foundationdb/pull/12420>`_
* Fixed the flags used for opening the backup encryption key file. `(PR #12424) <https://github.com/apple/foundationdb/pull/12424>`_
* Fixed backup encryption on S3. `(PR #12289) <https://github.com/apple/foundationdb/pull/12289>`_
* Added support for backup encryption via fdbbackup modify command. `(PR #12591) <https://github.com/apple/foundationdb/pull/12591>`_
* Added support for backup worker to use proxy from command line to upload to S3. `(PR #12566) <https://github.com/apple/foundationdb/pull/12566>`_
* Added metadata for encrypted backups. `(PR #12354) <https://github.com/apple/foundationdb/pull/12354>`_
* Added FileLevelEncryption field to BackupDescription JSON output. `(PR #12626) <https://github.com/apple/foundationdb/pull/12626>`_
* Added encryption key info to status JSON. `(PR #12657) <https://github.com/apple/foundationdb/pull/12657>`_
* Added SNI in TLS handshake. `(PR #12385) <https://github.com/apple/foundationdb/pull/12385>`_
* Added ARM support for Docker images. `(PR #12425) <https://github.com/apple/foundationdb/pull/12425>`_
* Added restore validation feature allowing backup/restore validation in a single cluster. `(PR #12648) <https://github.com/apple/foundationdb/pull/12648>`_
* Downgraded RocksDB to 8.11.5. `(PR #12651) <https://github.com/apple/foundationdb/pull/12651>`_

7.4.5
=====
* Same as 7.4.4 release with AVX enabled.

7.4.4
=====

* Fixed a race that could cause recovery to be stuck when purging old generations. `(PR #12214) <https://github.com/apple/foundationdb/pull/12214>`_
* Fixed TSS mismatch handling crashes. `(PR #12330) <https://github.com/apple/foundationdb/pull/12330>`_
* Fixed potential DatabaseContext leaks in multi-version client. `(PR #12308) <https://github.com/apple/foundationdb/pull/12308>`_
* Fixed double-encoding of URIs in requests to S3BlobStore. `(PR #12302) <https://github.com/apple/foundationdb/pull/12302>`_
* Fixed "Unknown error" when configuring regions. `(PR #12314) <https://github.com/apple/foundationdb/pull/12314>`_
* Improved TLS handshake process to avoid blocking main thread. `(PR #12346) <https://github.com/apple/foundationdb/pull/12346>`_
* Fixed an issue in TLog server code that was causing OOMs. `(PR #12298) <https://github.com/apple/foundationdb/pull/12298>`_

7.4.3
=====
* Same as 7.4.2 release with AVX enabled.

7.4.2
=====

* Fixed a backup restore speed regression. `(PR #12098) <https://github.com/apple/foundationdb/issues/12098>`_
* Added backup URL validation for directory traversals. `(PR #12143) <https://github.com/apple/foundationdb/issues/12143>`_
* Fixed an issue where backup status update transaction would not retry in case of failure. `(PR #12175) <https://github.com/apple/foundationdb/issues/12175>`_
* Added various improvements to bulk dump/load. `(PR #12135) <https://github.com/apple/foundationdb/issues/12135>`_
* Turned off replica consistency check knobs by default which were overloading storage servers. `(PR #12133) <https://github.com/apple/foundationdb/issues/12133>`_, `(PR #12136) <https://github.com/apple/foundationdb/issues/12136>`_
* Fixed an issue where source storage server could be overloaded by data movements with replica consistency check. `(PR #12176) <https://github.com/apple/foundationdb/issues/12176>`_
* Added support for checkall command with DCID. `(PR #12100) <https://github.com/apple/foundationdb/issues/12100>`_
* Optimized keyInfo lookup in commit proxy. `(PR #12106) <https://github.com/apple/foundationdb/issues/12106>`_

7.4.1
=====
* Same as 7.4.0 release with AVX enabled.

7.4.0
=====

Features (Supported)
--------------------
* Added support to restore from new backup's partitioned log files. `(PR #11901) <https://github.com/apple/foundationdb/pull/11901>`_
* Added LRU-like cache replacement for in-memory page checksums to save memory usage. `(PR #11194) <https://github.com/apple/foundationdb/pull/11194>`_
* Added gray failure features to track remote processes and allow complaints from storage servers. `(PR #11717) <https://github.com/apple/foundationdb/pull/11717>`_, `(PR #11753) <https://github.com/apple/foundationdb/pull/11753>`_
* Added network option to disable non-TLS connections. `(PR #9984) <https://github.com/apple/foundationdb/pull/9984>`_

Features (Experimental)
-----------------------
* Added support to bulk load TBs' snapshot of key-values from S3 to an empty cluster. `(Bulk Load User Guide) <https://github.com/apple/foundationdb/blob/main/documentation/sphinx/source/bulkload-user.rst>`_, `(PR #11369) <https://github.com/apple/foundationdb/pull/11369>`_
* Added support to bulk dump TBs' snapshot of key-values to S3 from an idle cluster. `(Bulk Dump User Guide) <https://github.com/apple/foundationdb/blob/main/documentation/sphinx/source/bulkdump.rst>`_, `(PR #11780) <https://github.com/apple/foundationdb/pull/11780>`_
* Added support to upload/download to/from S3 (for bulk dump and bulk load). `(PR #11899) <https://github.com/apple/foundationdb/pull/11899>`_
* Added support to perform exclusive read range lock that blocks user write traffic to a specific range. `(Range Lock User Guide) <https://github.com/apple/foundationdb/blob/main/documentation/sphinx/source/rangelock.rst>`_, `(PR #11693) <https://github.com/apple/foundationdb/pull/11693>`_
* Added multiple improvements to the version vector feature, so that commits are sent only to tlogs buddied with the storage server that will receive the mutations.
* Added support to compute mutation and accumulative checksums to conduct real-time detection of mutation corruptions on write path. `(PR #11255) <https://github.com/apple/foundationdb/pull/11255>`_
* Added support to detect hot shards and throttle commits to them. `(PR #10970) <https://github.com/apple/foundationdb/pull/10970>`_
* Added support to synthesize test data on a cluster. `(PR #11107) <https://github.com/apple/foundationdb/pull/11107>`_
* Added support to compare storage replicas on reads. `(PR #11235) <https://github.com/apple/foundationdb/pull/11235>`_
* Added gRPC integration with Flow. `(PR #11782) <https://github.com/apple/foundationdb/pull/11782>`_, `(PR #11892) <https://github.com/apple/foundationdb/pull/11892>`_, `(PR #12023) <https://github.com/apple/foundationdb/pull/12023>`_

Performance
-----------
* Improved storage performance with ptree optimizations. `(PR #11435) <https://github.com/apple/foundationdb/pull/11435>`_
* Added yields to backup agents to avoid slow tasks. `(PR #10878) <https://github.com/apple/foundationdb/pull/10878>`_

Fixes
-----
* Fixed a fdbmonitor issue on FreeBSD where child processes continued to run after fdbmonitor termination. `(PR #11361) <https://github.com/apple/foundationdb/pull/11361>`_
* Fixed issues where backup workers missed mutations and caused assertion failures. `(PR #11908) <https://github.com/apple/foundationdb/pull/11908>`_, `(PR #12026) <https://github.com/apple/foundationdb/pull/12026>`_, `(PR #12046) <https://github.com/apple/foundationdb/pull/12046>`_
* Fixed AuditStorage empty range read error. `(PR #12043) <https://github.com/apple/foundationdb/pull/12043>`_
* Fixed an issue where failover was triggered even though remote storage servers were lagging behind. `(PR #11054) <https://github.com/apple/foundationdb/pull/11054>`_
* Fixed an issue where fdbserver was not being able to join the cluster during an upgrade. `(PR #9814) <https://github.com/apple/foundationdb/pull/9814>`_
* Fixed an assert in GetMappedRange that depends on the range read returning once it has at least one result. `(PR #10522) <https://github.com/apple/foundationdb/pull/10522>`_
* Fixed an issue where clients connecting to coordination server were never getting a response. `(PR #10363) <https://github.com/apple/foundationdb/pull/10363>`_
* Fixed an issue where describeBackup() never updated continousLogEnd property. `(PR #10488) <https://github.com/apple/foundationdb/pull/10488>`_
* Fixed an issue where watch was stuck due to races. `(PR #11112) <https://github.com/apple/foundationdb/pull/11112>`_
* Fixed an issue where ConnectionMonitor would incorrectly close connections. `(PR #10495) <https://github.com/apple/foundationdb/pull/10495>`_
* Fixed an issue where TSS conversion can be stuck sometimes. `(PR #10711) <https://github.com/apple/foundationdb/pull/10711>`_
* Fixed an issue where status timeout error on Cluster Controller was incorrectly triggering recovery. `(PR #10791) <https://github.com/apple/foundationdb/pull/10791>`_

Status
------
* Added RocksDB version to status JSON. `(PR #11868) <https://github.com/apple/foundationdb/pull/11868>`_
* Added support to fetch a specific group of status JSON fields. `(PR #10927) <https://github.com/apple/foundationdb/pull/10927>`_
* Added gray failure excluded processes to status JSON. `(PR #11758) <https://github.com/apple/foundationdb/pull/11758>`_

Bindings
--------
* Fixed an issue where not calling Close() on the db object would result in memory leak in Go bindings. This is a breaking change since clients are now expected to close their db to avoid memory leak. `(PR #11394) <https://github.com/apple/foundationdb/pull/11394>`_
* Fixed an issue causing SIGSEGV when network routine was started multiple times concurrently in Go bindings. `(PR #11104) <https://github.com/apple/foundationdb/pull/11104>`_
* Fixed an issue where user's transaction function FoundationDB error was getting reset in Go bindings. `(PR #11810) <https://github.com/apple/foundationdb/pull/11810>`_
* Fixed an issue causing panic when connecting to database from multiple threads in Go bindings. `(PR #10702) <https://github.com/apple/foundationdb/pull/10702>`_
* Added support to cancel snapshots and R/O transactions in Go bindings. `(PR #11614) <https://github.com/apple/foundationdb/pull/11614>`_
* Added GetClientStatus method to database in Go bindings. `(PR #11627) <https://github.com/apple/foundationdb/pull/11627>`_

Other Changes
-------------
* Removed upgrade support from 6.2 and earlier TLogs and made xxhash checksum the default for TLog. `(PR #11667) <https://github.com/apple/foundationdb/pull/11667>`_
* Added rate keeper logs for zones with lowest tps. `(PR #11067) <https://github.com/apple/foundationdb/pull/11067>`_
* Added LOG_CONNECTION_ATTEMPTS_ENABLED and CONNECTION_LOG_DIRECTORY to log all incoming connections to an external file. `(PR #11704) <https://github.com/apple/foundationdb/pull/11704>`_
* Added exclude in progress signal to fdbcli. `(PR #11569) <https://github.com/apple/foundationdb/pull/11569>`_
* Added a sidecar container that refreshes S3 credentials. `(PR #11945) <https://github.com/apple/foundationdb/pull/11945>`_
* Fixed an issue where storage and tlog store types were not valid as part of configure command. `(PR #10876) <https://github.com/apple/foundationdb/pull/10876>`_
* Improved BytesWritten in MovingData trace event to account for non-overlapped server lists. `(PR #10076) <https://github.com/apple/foundationdb/pull/10076>`_

Dependencies
------------
* Upgraded boost to version 1.86. `(PR #11788) <https://github.com/apple/foundationdb/pull/11788>`_
* Upgraded awssdk to version 1.11.473. `(PR #11853) <https://github.com/apple/foundationdb/pull/11853>`_
* Upgraded RocksDB to 9.7.3. `(PR #11735) <https://github.com/apple/foundationdb/pull/11735>`_
* Added support for GCC 13 and Clang 19 compilers.


Earlier release notes
---------------------
* :doc:`7.3 (API Version 730) </release-notes/release-notes-730>`
* :doc:`7.2 (API Version 720) </release-notes/release-notes-720>`
* :doc:`7.1 (API Version 710) </release-notes/release-notes-710>`
* :doc:`7.0 (API Version 700) </release-notes/release-notes-700>`
* :doc:`6.3 (API Version 630) </release-notes/release-notes-630>`
* :doc:`6.2 (API Version 620) </release-notes/release-notes-620>`
* :doc:`6.1 (API Version 610) </release-notes/release-notes-610>`
* :doc:`6.0 (API Version 600) </release-notes/release-notes-600>`
* :doc:`5.2 (API Version 520) </release-notes/release-notes-520>`
* :doc:`5.1 (API Version 510) </release-notes/release-notes-510>`
* :doc:`5.0 (API Version 500) </release-notes/release-notes-500>`
* :doc:`4.6 (API Version 460) </release-notes/release-notes-460>`
* :doc:`4.5 (API Version 450) </release-notes/release-notes-450>`
* :doc:`4.4 (API Version 440) </release-notes/release-notes-440>`
* :doc:`4.3 (API Version 430) </release-notes/release-notes-430>`
* :doc:`4.2 (API Version 420) </release-notes/release-notes-420>`
* :doc:`4.1 (API Version 410) </release-notes/release-notes-410>`
* :doc:`4.0 (API Version 400) </release-notes/release-notes-400>`
* :doc:`3.0 (API Version 300) </release-notes/release-notes-300>`
* :doc:`2.0 (API Version 200) </release-notes/release-notes-200>`
* :doc:`1.0 (API Version 100) </release-notes/release-notes-100>`
