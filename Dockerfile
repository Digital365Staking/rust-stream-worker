FROM rust:1-bookworm AS build
RUN apt-get update && apt-get install -y cmake
WORKDIR /src
COPY . .
RUN cargo build --release --locked -p ingestd

FROM debian:bookworm-slim
COPY --from=build /src/target/release/ingestd /usr/local/bin/ingestd
USER 65532
ENTRYPOINT ["ingestd"]
