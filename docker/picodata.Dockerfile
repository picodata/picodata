FROM almalinux:8 AS builder

# Install rustup. The correct Rust version will be installed by rustup via
# the rust-toolchain.toml file.
RUN set -e; \
    curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | \
    sh -s -- -y --profile default --default-toolchain none
ENV PATH=/root/.cargo/bin:${PATH}

RUN dnf -y install dnf-plugins-core epel-release \
    && dnf config-manager --set-enabled powertools \
    && dnf module -y enable nodejs:22 \
    && dnf install -y --nobest \
                openssl-devel libunwind libunwind-devel \
                gcc gcc-c++ make cmake git libstdc++-static libtool patch \
                clang-devel nodejs npm \
    && dnf clean all

WORKDIR /build/picodata
COPY . .
RUN npm install -g corepack && corepack enable
RUN cargo build --locked --release --features webui

FROM almalinux:8

COPY --from=builder /build/picodata/target/release/picodata /usr/bin/picodata
COPY --from=builder /build/picodata/docker/config.yaml /etc/picodata/config.yaml

RUN dnf install -y tzdata && dnf clean all

RUN chmod 755 /usr/bin/picodata \
    && mkdir -p /var/lib/picodata && mkdir -p /var/run/picodata \
    && mkdir -p /usr/share/picodata \
    && groupadd -g 1000 picodata \
    && useradd -u 1000 -g 1000 picodata -s /usr/sbin/nologin \
    && chown 1000:1000 -R /var/lib/picodata /usr/share/picodata

USER 1000:1000
WORKDIR /var/lib/picodata

ENTRYPOINT ["/usr/bin/picodata"]
CMD ["run", "--config", "/etc/picodata/config.yaml"]
