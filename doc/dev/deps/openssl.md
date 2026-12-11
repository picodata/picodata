# Principles about OpenSSL

This document describes the principles of the project about OpenSSL. The
code of the build is in `crates/tarantool-build/src/lib.rs` and
`crates/tarantool-build/src/libcurl.rs`. The selection of libcurl is in
`curl.md`, which also defines the static build and the dynamic build.

## Principles

### 1. One OpenSSL in the process

picodata, its Rust dependencies and Tarantool use the OpenSSL of the system,
and only that one. These parts use OpenSSL:

- The `openssl` crate: TLS of pgproto and the validation of certificates
  (`src/tls.rs`, `src/pgproto/tls.rs` of picodata).
- The `native-tls` crate, which uses OpenSSL on Linux: TLS of LDAP
  (`src/auth/methods/ldap/config.rs` of picodata).
- Tarantool: TLS of iproto, and libcurl through it.

Two versions of OpenSSL in one process give conflicts.

### 2. OpenSSL is a shared library, and the build does not bundle it

The two builds link `libssl` as a shared library. `libcrypto` is a dependency
of `libssl`, thus the build does not link it separately.

The static build is static for other libraries, but not for OpenSSL. It sets
`OPENSSL_USE_STATIC_LIBS=FALSE` for cmake of Tarantool. The dynamic build
sets `ENABLE_BUNDLED_OPENSSL=OFF`. Tarantool can build its own OpenSSL
(`cmake/BuildOpenSSL.cmake`), but the build of picodata does not permit this.

Reason: the `openssl` crate finds the `libssl` of the system itself, and it
builds before Tarantool. Thus the build cannot give it a `libssl` that
Tarantool builds.

### 3. The searches must give the same library

Each side finds OpenSSL on its own:

- The Rust side: `openssl-sys`, with pkg-config or with the environment
  variables `OPENSSL_DIR`, `OPENSSL_LIB_DIR` and `OPENSSL_INCLUDE_DIR`.
- Cmake of Tarantool: `cmake/FindOpenSSL.cmake`, with pkg-config, with
  `OPENSSL_ROOT_DIR` or in the system directories.
- The check of the bundled libcurl (`curl.md`): with pkg-config only.

The build does not connect the searches. If a developer points one side
to a different OpenSSL (for example, to an older version in a different
directory), that developer must point the other sides to the same OpenSSL.
If not, the check of libcurl uses a different OpenSSL, or the process has
two versions of OpenSSL.

### 4. The bundled libcurl must be compatible with the OpenSSL of the system

Before a build selects the bundled libcurl, the build checks that the bundled
libcurl compiles with the OpenSSL of the system. If it is not compatible, the
build uses the system libcurl or stops. The rules and the check are in
`curl.md`.

### 5. The code accepts the differences between the versions of OpenSSL

The build files do not set a minimum or a maximum version of OpenSSL for the
code, with one exception: `debian/control` needs `libssl-dev (>= 1.1)` to
build the package. The differences between the versions are in the code.

Example: OpenSSL 4 returns `const` pointers from some functions, and the code
of iproto accepts them.

## Consequences

- The build host needs the development package of OpenSSL (`openssl-devel` or
  `libssl-dev`), also for the static build.
- The binary needs `libssl.so` of the system at runtime, also the binary of
  the static build. A package of picodata must depend on it.
