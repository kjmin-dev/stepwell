# syntax=docker/dockerfile:1
FROM rust:1-slim-trixie AS build
# aws-lc and SQLite are compiled from source.
RUN apt-get update && apt-get install --yes --no-install-recommends cmake g++ make
# The version of rust-toolchain.toml, without the parts for development.
ENV RUSTUP_TOOLCHAIN=1.101.0
RUN rustup toolchain install "$RUSTUP_TOOLCHAIN" --profile minimal
WORKDIR /source
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/source/target \
    cargo build --release --locked -p stepwell-server \
    && cp target/release/stepwell-server /stepwell-server \
    && mkdir /data

FROM gcr.io/distroless/cc-debian13:nonroot
COPY --from=build /stepwell-server /usr/local/bin/stepwell-server
COPY --from=build --chown=nonroot:nonroot /data /data
WORKDIR /data
VOLUME /data
EXPOSE 7400 7401
ENTRYPOINT ["stepwell-server"]
CMD ["serve"]
