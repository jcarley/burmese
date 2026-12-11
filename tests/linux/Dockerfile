# Linux test image (python 3.12 + Rust + uv), used by `make test-linux` (the
# full Rust + Python suites) and `make test-linux-memory` (PSS vs Celery).
FROM python:3.12-slim-bookworm

# Pinned: the code needs a recent stable (let-chains, edition 2024).
ARG RUST_TOOLCHAIN=1.100.1

RUN apt-get update \
    && apt-get install -y --no-install-recommends build-essential curl ca-certificates procps \
    && rm -rf /var/lib/apt/lists/*
RUN curl -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal --default-toolchain ${RUST_TOOLCHAIN}
COPY --from=ghcr.io/astral-sh/uv:0.13.13 /uv /usr/local/bin/uv

ENV PATH=/src/.venv/bin:/root/.cargo/bin:$PATH \
    VIRTUAL_ENV=/src/.venv \
    CARGO_TARGET_DIR=/build/target \
    BURMESE_PY=/src/.venv/bin/python
WORKDIR /src

COPY . .
# Everything is compiled here, once: the extension (maturin) and the Rust test
# binaries, so `docker run` only runs tests.
RUN uv venv --python /usr/local/bin/python3.12 .venv \
    && uv pip install maturin -e '.[test,interop]' \
    && maturin develop \
    && cargo test --workspace --no-run

CMD ["pytest", "tests"]
