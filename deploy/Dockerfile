# Build dari root repo:  docker build -f deploy/Dockerfile -t zilog-fs:latest .
FROM rust:1-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY vendor ./vendor
COPY src ./src
RUN cargo build --release && strip target/release/zilog-fs

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=build /src/target/release/zilog-fs /usr/local/bin/zilog-fs
COPY deploy/entrypoint.sh /usr/local/bin/entrypoint.sh
RUN chmod +x /usr/local/bin/entrypoint.sh
EXPOSE 2049 7001 9000 9001
ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
CMD ["master"]
