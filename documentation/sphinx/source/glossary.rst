########
Glossary
########

.. glossary::

   Atomic operation
      A mutation applied by the database without requiring the client to read the
      current value first. Examples include addition, bitwise operations, and
      compare-and-clear. See :doc:`developer-guide`.

   Cluster file
      A file containing the cluster description and coordinator addresses that
      clients and servers use to connect to a FoundationDB cluster.

   Cluster controller
      A singleton process, elected through the coordinators, that monitors
      processes and recruits cluster roles. See :doc:`architecture`.

   Commit proxy
      A process that coordinates transaction commits, obtains commit versions,
      asks resolvers to check conflicts, and writes mutations to transaction logs.
      See :doc:`architecture`.

   Commit version
      The version assigned to a transaction when it commits. All reads and writes
      in a committed transaction are applied atomically at that version.

   Coordinator
      A server process that helps clients and servers locate the cluster
      controller and supports its election. Coordinators do not normally store
      user data.

   Data distributor
      A singleton role that assigns key ranges to storage servers and balances
      data distribution across the cluster. See :doc:`architecture`.

   Directory layer
      A :term:`layer` that maps application-level directory names to key prefixes,
      making it easier to organize data without manually managing byte prefixes.

   GRV proxy
      A get-read-version proxy. It supplies clients with read versions and works
      with Ratekeeper to regulate transaction throughput. See :doc:`architecture`.

   Joshua
      The distributed correctness-testing framework used to run FoundationDB
      simulation tests. It is maintained separately in the ``fdb-joshua``
      repository.

   Layer
      An application or library built on the ordered transactional key-value API
      to provide a data model, index, query language, or other higher-level
      abstraction. See :doc:`layer-concept`.

   Range read
      A read of all keys in a contiguous portion of the ordered key space.
      FoundationDB's sorted keys make prefix and range reads efficient.

   Ratekeeper
      A singleton role that monitors cluster load and limits the rate at which
      GRV proxies issue read versions when the cluster approaches saturation.
      See :doc:`architecture`.

   Read version
      The version at which a transaction reads the database. Reads within one
      transaction use the same snapshot unless explicitly configured otherwise.

   Resolver
      A process that detects conflicts between the reads of a committing
      transaction and recent committed writes. See :doc:`architecture`.

   Snapshot read
      A read that does not add a read conflict range to the transaction. It sees
      the transaction's read version without causing a commit conflict if the
      read keys change.

   Storage server
      A process responsible for storing and serving one or more ranges of the key
      space. See :doc:`architecture`.

   Subspace
      A key prefix used by an application to namespace related keys. The Tuple
      layer provides deterministic encoding of values within a subspace. See
      :doc:`data-modeling`.

   Tenant
      A named isolation boundary that gives an application or tenant a separate
      key-space view and can be used with tenant-specific configuration.

   Transaction log
      A process that durably records committed mutations before they are applied
      to storage servers. See :doc:`architecture`.

   Tuple
      An ordered collection of typed values encoded into a FoundationDB key by
      the Tuple layer. Tuple encoding preserves ordering for supported types.
      See :doc:`data-modeling`.
