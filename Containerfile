# syntax=docker/dockerfile:1
ARG RUST_VERSION=1.94.1
FROM docker.io/rust:${RUST_VERSION}-slim-trixie AS build

WORKDIR /app

# Install build dependencies
RUN apt-get update \
    && apt-get install -y --no-install-recommends pkg-config ca-certificates libssl-dev \
    && rm -rf /var/lib/apt/lists/*

# Pre-cache dependencies
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY config ./config
COPY tests ./tests

RUN cargo build --release

# Runtime image
FROM docker.io/debian:trixie-slim AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates openssl\
    && rm -rf /var/lib/apt/lists/*

# Create non-root user
RUN useradd -m -u 10001 appuser

WORKDIR /app
COPY --from=build /app/target/release/free-pop3-to-gmail /app/free-pop3-to-gmail
COPY config/config.example.toml /app/config/config.example.toml

# Create dirs used by the app
RUN mkdir -p /app/logs /app/state /app/secrets /app/config \
    && chown -R appuser:appuser /app

USER appuser

ENV RUST_LOG=info

# Persist runtime data/config
VOLUME ["/app/logs", "/app/state", "/app/secrets", "/app/config"]

# Use APP__CONFIG_PATH to point to a mounted config file
CMD ["/app/free-pop3-to-gmail"]
