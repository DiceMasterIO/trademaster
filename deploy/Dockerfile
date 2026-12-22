# Image of trademaster-cli, for the worker and the migration job. Build from the repository root:
#   docker build -f deploy/Dockerfile --build-arg VERSION=1.0.0 --build-arg REVISION=$(git rev-parse HEAD) -t trademaster-cli:1.0.0 .
# Keep both base images on the same Debian release, or the binary may not start.
ARG RUST_IMAGE=rust:1.89-slim-bookworm@sha256:d7fc7de78bb8c1469933aeecbf801314d30d7d6e9f0578bba4cfa285bfa37fe6
ARG RUNTIME_IMAGE=gcr.io/distroless/cc-debian12:nonroot@sha256:9dac0a79194e45a7da0158a9c6da57b217585af0786db3845d1f0ec1a0dd182f

FROM ${RUST_IMAGE} AS build
WORKDIR /src
COPY . .
RUN cargo build --release --locked -p trademaster-cli

FROM ${RUNTIME_IMAGE}
ARG VERSION=dev
ARG REVISION=unknown
LABEL org.opencontainers.image.title="trademaster-cli" \
      org.opencontainers.image.source="https://github.com/DiceMasterIO/trademaster" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${REVISION}"
COPY --from=build /src/target/release/trademaster-cli /usr/local/bin/trademaster-cli
COPY --from=build /src/LICENSE /licenses/LICENSE
# Numeric, so that Kubernetes can tell the user is not root.
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/trademaster-cli"]
CMD ["worker"]
