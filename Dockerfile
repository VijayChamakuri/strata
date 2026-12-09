FROM rust:1.100.1-slim-bookworm AS builder
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates

FROM builder AS build-strata
RUN cargo build --release -p strata-raftlog-server --bin strata \
    && strip target/release/strata \
    && mkdir -p /data

FROM builder AS build-operator
RUN cargo build --release -p strata-operator --bin strata-operator \
    && strip target/release/strata-operator

FROM gcr.io/distroless/cc-debian12:nonroot AS operator
COPY --from=build-operator /src/target/release/strata-operator /usr/local/bin/strata-operator
USER nonroot:nonroot
ENTRYPOINT ["/usr/local/bin/strata-operator"]

FROM gcr.io/distroless/cc-debian12:nonroot AS strata
COPY --from=build-strata --chown=65532:65532 /data /data
COPY --from=build-strata /src/target/release/strata /usr/local/bin/strata
ENV STRATA_DATA_DIR=/data
VOLUME ["/data"]
USER nonroot:nonroot
ENTRYPOINT ["/usr/local/bin/strata"]
CMD ["serve"]
