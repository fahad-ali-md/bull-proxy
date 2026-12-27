# syntax=docker/dockerfile:1
# web/dist is committed to the build context and compiled into the binary, so Node is not needed.
FROM rust:1-bookworm AS build
WORKDIR /src
# Dependencies first: this layer is reused until Cargo.toml or Cargo.lock change.
COPY Cargo.toml Cargo.lock ./
RUN mkdir src && echo 'fn main() {}' > src/main.rs && touch src/lib.rs \
    && cargo build --release --locked && rm -rf src
COPY . .
RUN touch src/main.rs src/lib.rs && cargo build --release --locked && mkdir /data

# No shell, no package manager, runs as uid 65532.
FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=build /src/target/release/bullproxy /usr/local/bin/bullproxy
COPY --from=build --chown=65532:65532 /data /data
COPY LICENSE THIRD_PARTY.md /usr/share/doc/bullproxy/
ENV HOST=0.0.0.0 BULLPROXY_DATA=/data
VOLUME /data
EXPOSE 20128
HEALTHCHECK --interval=30s --timeout=5s --start-period=5s CMD ["/usr/local/bin/bullproxy", "health"]
ENTRYPOINT ["/usr/local/bin/bullproxy"]
