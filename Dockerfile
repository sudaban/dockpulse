FROM rust:1-slim-trixie AS builder
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/app/target \
    cargo build --release --locked \
    && cp target/release/dockpulse /usr/local/bin/dockpulse \
    && mkdir /data

FROM gcr.io/distroless/cc-debian13
COPY --from=builder /usr/local/bin/dockpulse /usr/local/bin/dockpulse
COPY --from=builder --chown=65532:65532 /data /data
VOLUME /data
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/dockpulse"]
