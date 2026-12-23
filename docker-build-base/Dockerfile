ARG TARANTOOL_VERSION

FROM docker-public.binary.picodata.io/tarantool:${TARANTOOL_VERSION}

ENV PATH=/usr/local/bin:/root/.cargo/bin:/root/.local/bin:${PATH}
ENV LD_LIBRARY_PATH=/usr/local/lib64:$LD_LIBRARY_PATH

RUN rm -f /etc/yum.repos.d/pgdg-redhat-all.repo \
    && dnf -y install dnf-plugins-core \
    && dnf config-manager --set-enabled powertools \
    && dnf module -y enable nodejs:20 postgresql:16 \
    && curl --silent --location https://dl.yarnpkg.com/rpm/yarn.repo -o /etc/yum.repos.d/yarn.repo \
    && rpm --import https://dl.yarnpkg.com/rpm/pubkey.gpg \
    && curl --silent --location https://download.picodata.io/tarantool-picodata/el/picodata.repo -o /etc/yum.repos.d/picodata.repo \
    && rpm --import https://download.picodata.io/tarantool-picodata/picodata.gpg.key \
    && dnf install -y --nobest \
           bzip2-devel \
           cmake \
           curl-devel \
           findutils \
           git \
           gcc \
           gcc-c++ \
           clang-devel \
           golang \
           libcurl-devel \
           libffi-devel \
           libicu-devel \
           libstdc++-static \
           libtool \
           libunwind \
           libunwind-devel \
           libyaml-devel \
           libzstd-devel \
           make \
           nodejs \
           openssl-devel \
           patch \
           readline-devel \
           yarn \
           zlib-devel \
           postgresql \
           cpio \
           file \
           tzdata \
    && npm install -g corepack \
    # use corepack to install and manage yarn version
    && corepack enable \
    # Python comes from uv only, see below. LLVM still pulls python3.12 for its
    # own scripts, keep it but drop the unversioned python3 it registers.
    && alternatives --remove python3 /usr/bin/python3.12 \
    && test ! -e /usr/bin/python3 \
    && dnf clean all && \
    mkdir -p $(go env GOPATH)/bin && \
    export PATH=$(go env GOPATH)/bin:$PATH && \
    git clone https://github.com/magefile/mage.git && \
    cd mage && go run bootstrap.go && cd .. && rm -rf mage && \
    git clone https://github.com/tarantool/cartridge-cli.git && \
    cd cartridge-cli && git checkout 2.12.2 && \
    mage build && mv ./cartridge /usr/local/bin && cd .. && rm -rf cartridge-cli

# Install Rust and Cargo via rustup. Version is taken from rust-toolchain.toml
# Make toolchain the default so that `cargo install` below works
COPY rust-toolchain.toml /tmp/rust-toolchain.toml
RUN set -e; \
    cd /tmp && \
    curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | \
      sh -s -- -y --profile default --default-toolchain none && \
    . ~/.cargo/env && \
    # we could use `rustup install --default` here, but it doesn't work: \
    # https://github.com/rust-lang/rustup/issues/5341 \
    rustup install && \
    rustup default $(rustup toolchain list -q) && \
    rm /tmp/rust-toolchain.toml
# The correct rust version should be installed in the image, don't auto-download
ENV RUSTUP_AUTO_INSTALL=0

# Install 3rd-party Rust devtools
ARG DENY_VERSION=0.18.9
ARG NEXTEST_VERSION=0.9.140

RUN cargo install --locked \
    # NOTE: we pin version because these guys love to bump MSRV as early as new
    # version of Rust released, but we do not bump it that fast.
    cargo-deny@${DENY_VERSION} \
    cargo-nextest@${NEXTEST_VERSION}

# install sccache for compilation caching
RUN set -e; \
SCCACHE_VERSION="v0.8.0"; \
SCCACHE_BINARY="sccache-${SCCACHE_VERSION}-x86_64-unknown-linux-musl"; \
curl -sSL "https://github.com/mozilla/sccache/releases/download/${SCCACHE_VERSION}/${SCCACHE_BINARY}.tar.gz" | tar -xz && \
mv "${SCCACHE_BINARY}/sccache" /usr/local/bin/ && \
chmod +x /usr/local/bin/sccache && \
rm -rf "${SCCACHE_BINARY}"

# install sql-formatter (used by the lint job via `make lint-sql`)
# NOTE: we pin the version because the formatter's output changes between
# releases, and the committed SQL corpus is byte-compared against it.
# Keep in sync with SQL_FORMATTER_VERSION in the root Makefile — `make lint-sql`
# asserts the installed version, so drift fails the lint job loudly.
RUN npm install -g sql-formatter@15.8.2

# install prek (used by the validate-commit-headers job)
RUN set -e; \
PREK_VERSION="v0.4.4"; \
PREK_BINARY="prek-x86_64-unknown-linux-musl"; \
curl -sSL "https://github.com/j178/prek/releases/download/${PREK_VERSION}/${PREK_BINARY}.tar.gz" | tar -xz && \
mv "${PREK_BINARY}/prek" /usr/local/bin/ && \
chmod +x /usr/local/bin/prek && \
rm -rf "${PREK_BINARY}"

COPY docker-build-base/ci-log-section /usr/bin/ci-log-section
COPY tools/clone.sh /usr/bin/clone.sh

# install uv
RUN curl -LsSf https://astral.sh/uv/install.sh | sh
RUN uv --version

# The only Python in the image is managed by uv (links in /root/.local/bin).
ENV UV_PYTHON_PREFERENCE=only-managed
COPY .python-version /tmp/.python-version
RUN uv python install "$(cat /tmp/.python-version)" --default --preview-features python-install-default \
    && python3 --version \
    && rm /tmp/.python-version

# Pre-build the hook environments so validate-commit-headers needs no network
# at test time. prek fetches uv from GitHub (public PyPI is unreliable in CI)
# and caches the hook repo and its venv under PREK_HOME.
ENV PREK_HOME=/root/.cache/prek
COPY .pre-commit-config.yaml /tmp/precommit/
RUN cd /tmp/precommit \
    && git init -q \
    && PREK_UV_SOURCE=github prek prepare-hooks \
    && rm -rf /tmp/precommit

# install glauth for ldap tests
RUN set -e; \
    cd /bin; \
    curl -L -o glauth https://github.com/glauth/glauth/releases/download/v2.3.2/glauth-linux-amd64 && \
    chmod +x glauth

# Timezone
RUN ln -fs /usr/share/zoneinfo/Europe/Moscow /etc/localtime

# Jobs use the interpreter installed above and never download another one
ENV UV_PYTHON_DOWNLOADS=never
