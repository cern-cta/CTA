# cta-test-frontend

A frontend answering the admin commands, the workflow events and the health checks with canned records, for the Python tests of the native binding in `cta-sdk`.
It is never installed nor packaged.

```shell
cargo run -p cta-test-frontend -- --data lib/python/cta-sdk/tests/unit/cta/sdk/daos/cta_admin/data --record calls.jsonl
```

With the `kerberos` feature and its `--kerberos` option, it only accepts the admin commands authenticated with Kerberos.

It listens on a free port of the loopback interface, and prints its URL once ready.
The records come from the `cta-admin --jsonl` samples in the `--data` directory; the commands and the events received are appended to the `--record` file as JSON.
The `--scenario` option makes it fail or hang, see `--help`.
