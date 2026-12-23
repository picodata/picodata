FROM ubuntu:22.04
ENV DEBIAN_FRONTEND=noninteractive

RUN apt update && apt install -y curl;

RUN curl -L https://tarantool.io/release/2/installer.sh | bash;

RUN apt install -y \
    gcc \
    git \
    libssl-dev \
    pkg-config \
    tarantool=2.11.7.g4e04060150-1 \
    tarantool-dev=2.11.7.g4e04060150-1 \
    ;

# Install Rust and Cargo via rustup. Version is taken from rust-toolchain.toml
COPY rust-toolchain.toml /tmp/rust-toolchain.toml
RUN set -e; \
    cd /tmp && \
    curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs |\
      sh -s -- -y --profile default --default-toolchain none && \
    . ~/.cargo/env && \
    rustup install && \
    rustup default $(rustup toolchain list -q) && \
    rm /tmp/rust-toolchain.toml
# The correct rust version should be installed in the image, don't auto-download
ENV RUSTUP_AUTO_INSTALL=0
ENV PATH=/root/.cargo/bin:${PATH}

COPY tarantool/docker/ci-log-section /usr/bin/ci-log-section
