FROM golang:1.25.7-bookworm AS go-build
WORKDIR /src
COPY go.mod go.sum ./
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/agentd ./agent/cmd/agentd

FROM rust:1.89-bookworm AS rust-build
WORKDIR /src
RUN apt-get update \
    && apt-get install -y --no-install-recommends libprotobuf-dev protobuf-compiler \
    && rm -rf /var/lib/apt/lists/*
COPY . .
RUN CARGO_PROFILE_RELEASE_LTO=false CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16 \
    cargo build --manifest-path agent/cli/Cargo.toml --release

FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl git ripgrep \
    && rm -rf /var/lib/apt/lists/*
COPY --from=go-build /out/agentd /usr/local/bin/agentd
COPY --from=rust-build /src/agent/cli/target/release/twilight /usr/local/bin/twilight-agent
COPY . /app
WORKDIR /app
ENV PATH="/usr/local/bin:${PATH}"
