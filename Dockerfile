FROM rust:1.100-slim-trixie AS build
WORKDIR /build
# Two jobs, because the image is built on a server other projects share.
ENV CARGO_BUILD_JOBS=2
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN --mount=type=cache,target=/usr/local/cargo/registry --mount=type=cache,target=/build/target \
    cargo build --release --locked && cp target/release/herald /herald

FROM debian:trixie-slim
# The certificates Telegram's own is checked against.
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
RUN useradd --system --uid 10001 herald && install -d -o herald -m 700 /data
USER herald
COPY --from=build /herald /usr/local/bin/herald
ENV HERALD_LISTEN=0.0.0.0:8080 HERALD_DATABASE=/data/herald.db
VOLUME /data
CMD ["herald"]
