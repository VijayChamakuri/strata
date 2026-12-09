FROM rust:1.100.1-slim-bookworm AS builder
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
RUN cargo build --release -p strata-server --bin strata \
    && strip target/release/strata \
    && mkdir -p /data

FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=builder --chown=65532:65532 /data /data
COPY --from=builder /src/target/release/strata /usr/local/bin/strata
ENV STRATA_DATA_DIR=/data
VOLUME ["/data"]
USER nonroot:nonroot
ENTRYPOINT ["/usr/local/bin/strata"]
CMD ["serve"]
