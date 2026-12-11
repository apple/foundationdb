# Run the binding tester with an installed Python binding

The binding tester supports source checkouts without generated Python files when
you select the Python binding already installed in the active interpreter.
Install the `foundationdb` Python package and the native client library from
the same release. Set `FDB_BINDINGTESTER_USE_INSTALLED_PYTHON=1` when running the
harness. The Python reference tester inherits this setting and uses the same
interpreter.

Run only against a disposable test cluster. The binding tester clears the
target database before inserting test instructions.

```sh
FDB_BINDINGTESTER_USE_INSTALLED_PYTHON=1 \
  python bindings/bindingtester/bindingtester.py python --compare python \
  --test-name api --num-ops 25 --api-version 740 \
  --cluster-file /path/to/disposable/fdb.cluster
```

This example uses a FoundationDB 7.4 Python binding. The installed binding and
both testers must support the selected API version. Leave the environment
variable unset for the usual build-tree workflow.

The checked-out scripted tests may depend on Python behavior introduced after
the installed release. For example, the scripted suite on main tests whether a
missing value can be used as a boolean, which raises a TypeError in the 7.4.3
Python client.
