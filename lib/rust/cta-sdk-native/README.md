# cta-sdk-native

The Python binding of `cta-client`, shipped in the `cta-sdk` Python package as the private module `cta.sdk._native`.

It only lists the classes of the module. They are generated and written in the crates below, behind their `python` feature:

* `cta-model`: the models, by `#[derive(PyModel)]`.
* `cta-client`: the data access objects, by `#[py_dao]`, and the client (`cta_client::python`).

`cta-sdk` builds it with maturin (`lib/python/cta-sdk/build_backend.py`), and tests it in its Python unit tests.
After adding a class, add it to the module here.
After changing a class or a method, update the type stubs with `lib/python/cta-sdk/scripts/gen_native_stubs.py`.

`cargo test` at the root of the repository leaves this crate out, and `--workspace` needs `--exclude cta-sdk-native`.
The `python` features it enables apply to all the crates built with it, whose tests then cannot be linked: an extension module gets the Python symbols from the interpreter loading it.
