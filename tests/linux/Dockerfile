# Linux test image (python 3.12 + Rust + uv), used by `make test-linux-memory`
# to run the Linux-only tests (PSS memory vs Celery, cgroup v2 sizing).
FROM python:3.12-slim-bookworm

RUN apt-get update \
    && apt-get install -y --no-install-recommends build-essential curl ca-certificates procps \
    && rm -rf /var/lib/apt/lists/*
RUN curl -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal
COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv

ENV PATH=/src/.venv/bin:/root/.cargo/bin:$PATH \
    VIRTUAL_ENV=/src/.venv \
    CARGO_TARGET_DIR=/build/target
WORKDIR /src

COPY . .
RUN uv venv --python /usr/local/bin/python3.12 .venv \
    && uv pip install maturin -e '.[test]' \
    && maturin develop

CMD ["pytest", "tests"]
