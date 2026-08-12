FROM rust:1.92-bookworm AS builder

WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY sql ./sql
COPY src ./src
COPY tests ./tests

RUN cargo build --locked --release --bin ethereum_ingestor --bin ethereum_init_schema

FROM debian:bookworm-slim AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /build/target/release/ethereum_ingestor /usr/local/bin/ethereum_ingestor
COPY --from=builder /build/target/release/ethereum_init_schema /usr/local/bin/ethereum_init_schema

ENTRYPOINT ["ethereum_ingestor"]
CMD ["probe"]
