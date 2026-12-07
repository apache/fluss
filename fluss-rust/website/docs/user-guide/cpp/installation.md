---
sidebar_position: 1
---
# Installation

The C++ bindings are not yet published as a package. You need to build from source.

**Prerequisites:** CMake 3.22+, C++17 compiler, Rust 1.95+, Apache Arrow C++ library. UnionRead also requires libclang and, on Linux, OpenSSL development headers and libraries.

UnionRead is enabled by default. To build without its Paimon and RocksDB dependencies,
use `-DFLUSS_ENABLE_UNION_READ=OFF` with CMake or `--define fluss_union_read=false` with Bazel.

```bash
git clone https://github.com/apache/fluss.git
cd fluss/fluss-rust
```

Install dependencies:

```bash
# macOS
brew install cmake arrow

# Ubuntu/Debian
sudo apt-get install cmake libarrow-dev libssl-dev libclang-dev
```

If Arrow is not available via package manager, build from source:

```bash
git clone https://github.com/apache/arrow.git
cd arrow/cpp
cmake -B build -DARROW_BUILD_SHARED=ON
cmake --build build
sudo cmake --install build
```

Build the C++ bindings:

```bash
cd bindings/cpp
mkdir -p build && cd build

# Debug mode
cmake ..

# Or Release mode
cmake -DCMAKE_BUILD_TYPE=Release ..

# Build
cmake --build .
```

This produces:
- `libfluss_cpp.a` (Static library)
- `fluss_cpp_example` (Example executable)
- Header files in `include/`

## Integrating into Your Project

**Option 1: CMake FetchContent**

```cmake
include(FetchContent)
FetchContent_Declare(
    fluss-cpp
    GIT_REPOSITORY https://github.com/apache/fluss.git
    SOURCE_SUBDIR fluss-rust/bindings/cpp
)
FetchContent_MakeAvailable(fluss-cpp)

target_link_libraries(your_target PRIVATE fluss_cpp)
```

**Option 2: Local checkout**

Link the SDK target so the compile definitions, Rust archive and platform libraries match
the selected UnionRead build.

```cmake
add_subdirectory(vendor/fluss-rust/bindings/cpp)
target_link_libraries(your_target PRIVATE fluss_cpp)
```

If you distribute prebuilt archives, ship both the CMake wrapper and Cargo static library
(both are named `libfluss_cpp.a` in their respective build directories). Use the example's
link command from `cmake --build <build-dir> --verbose` for the platform libraries, and
define `FLUSS_ENABLE_UNION_READ` for consumers only when the archives include UnionRead.
