---
sidebar_position: 1
title: Building Fluss
---

# Building Fluss from Source

This page covers how to build Fluss from sources.

In order to build Fluss you need to get the source code by [cloning the git repository](https://github.com/apache/fluss).

In addition, you need **Maven 3.8.6** and a **JDK** (Java Development Kit). Fluss requires **Java 11** to build.
To build for Java 8 instead, see [Building for Java 8](#building-for-java-8).

The Iceberg 1.12 lake plugin (`fluss-lake-iceberg-1.12`) also needs a **JDK 17** installation, which it uses as a
[Maven toolchain](https://maven.apache.org/guides/mini/guide-using-toolchains.html) while Maven itself keeps running on Java 11.
The JDK 17 is found automatically in `~/.m2/toolchains.xml`, through `JAVA<version>_HOME` environment variables
(e.g. `JAVA17_HOME`), or in common install locations such as SDKMAN! and `/Library/Java/JavaVirtualMachines`.
To build without it, skip the plugin, which also leaves it out of the binary distribution: `mvn clean install -DskipTests -Dskip.iceberg-1.12`.
If the build fails with `Non-existing JDK home configuration`, remove the entry for that JDK from `~/.m2/toolchains.xml`.

To clone from git, enter:

```bash
git clone git@github.com:apache/fluss.git
```

If you want to build a specific release or release candidate, have a look at the existing tags using

```bash
git tag -n
```

and checkout the corresponding branch using

```bash
git checkout <tag>
```

The simplest way of building Fluss is by running:

```bash
mvn clean install -DskipTests
```

This instructs [Maven](http://maven.apache.org) (`mvn`) to first remove all existing builds (`clean`) and then create a new Fluss binary (`install`).

:::tip
Using the included [Maven Wrapper](https://maven.apache.org/wrapper/) by replacing `mvn` with `./mvnw` ensures that the correct Maven version is used.
:::

To speed up the build you can:
- skip tests by using ` -DskipTests`
- use Maven's parallel build feature, e.g., `mvn package -T 1C` will attempt to build 1 module for each CPU core in parallel.

The build script will be:
```bash
mvn clean install -DskipTests -T 1C
```

**NOTE**:
- For local testing, it's recommend to use directory `${project}/build-target` in project.
- For deploying distributed cluster, it's recommend to use binary file named `fluss-xxx-bin.tgz`, the file is in directory `${project}/fluss-dist/target`.

## Building for Java 8

Fluss compiles for Java 11 by default. To compile for Java 8, run Maven on a JDK 8 installation and turn on the `java8` profile:

```bash
mvn clean install -DskipTests -Pjava8
```

The `java8` profile compiles the Java sources with a Java 8 target and leaves out the parts that cannot build on Java 8:
- the Iceberg lake plugins (`fluss-lake-iceberg` and `fluss-lake-iceberg-1.12`) are not compiled, because the Iceberg versions they use need a newer Java
- the Spark tests that use Iceberg are excluded
- the Spotless code formatting check is skipped

CI checks this build in its `Compile Java 8` job.

## Building the Rust client (fluss-rust)

The Rust client and examples live in `fluss-rust/crates/`; the Python, C++ and Elixir
bindings are under `fluss-rust/bindings/`. Use rustup with the toolchain selected by
`fluss-rust/rust-toolchain.toml`. Regular builds use the checked-in protocol types.
When `fluss-rpc/src/main/proto/FlussApi.proto` changes, install `protoc`, run
`fluss-rust/crates/fluss/regen.sh` and commit the regenerated code.

Run the following commands from `fluss-rust/`:

```bash
cargo build --locked -p fluss-rs
cargo test -p fluss-rs --lib
# Filter by test name, for example:
cargo test -p fluss-rs --lib consumer_group
```

To include the examples and bindings, install the binding prerequisites below, then run
`cargo build --workspace --all-targets` and `cargo test --workspace`.

The integration tests use Docker. To run the Rust client suite:

```bash
RUST_TEST_THREADS=1 cargo test -p fluss-rs --features integration_tests --test test_fluss
```

### Python bindings

With Python 3.9+ and [uv](https://docs.astral.sh/uv/), build the test cluster helper
and the local extension before running pytest:

```bash
cargo build -p fluss-test-cluster
cd bindings/python
uv sync --extra dev --no-install-project
uv run --no-sync maturin develop --uv
uv run --no-sync pytest test/ -v
```

To use an existing test cluster instead of starting one, set
`FLUSS_BOOTSTRAP_SERVERS=127.0.0.1:9123` for the pytest command. Set
`FLUSS_SASL_BOOTSTRAP_SERVERS` separately if the SASL listener uses another address.

### C++ bindings

Install the [C++ build prerequisites](https://fluss.apache.org/docs/next/apis/cpp/installation/).
From `fluss-rust/`, enable the test target and run CTest:

```bash
cargo build -p fluss-test-cluster
cmake -S bindings/cpp -B bindings/cpp/build -DFLUSS_ENABLE_TESTING=ON
cmake --build bindings/cpp/build
ctest --test-dir bindings/cpp/build --output-on-failure
```

### Formatting and license checks

Install [cargo-deny](https://embarkstudios.github.io/cargo-deny/) with
`cargo install cargo-deny --locked`. From `fluss-rust/`, run:

```bash
cargo fmt --all -- --check
cargo clippy --all-targets --workspace -- -D warnings
cargo deny check licenses
```
