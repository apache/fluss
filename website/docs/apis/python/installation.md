---
sidebar_position: 1
---
# Installation

Install the released `pyfluss` package in your Python environment. Import it as `fluss`:

```bash
python -m pip install pyfluss
python -c "import fluss; print(fluss.__file__)"
```

## Building From Source (Optional)

To try unreleased features, build from the same checkout as the documentation.
Use Python 3.9 or later and Rust via rustup. In a POSIX shell:

```bash
git clone https://github.com/apache/fluss.git
cd fluss/fluss-rust/bindings/python
python -m venv .venv
source .venv/bin/activate
python -m pip install 'maturin>=1.9,<2'
maturin develop
```

To install elsewhere, build a wheel instead of using `maturin develop`:

```bash
maturin build --release --out dist
python -m pip install dist/pyfluss-*.whl
```

Run the [write and read example](./example/index.md) outside the source directory
to check the installed package.
