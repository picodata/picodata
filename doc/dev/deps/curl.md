# Selection of libcurl

This document describes how the build of picodata selects libcurl: the
bundled one or the system one. The principles about OpenSSL are in
`openssl.md`.

## Definitions

- **Bundled libcurl**: the libcurl in `tarantool-sys/third_party/curl`, with
  the bundled c-ares and nghttp2. Its version is in
  `third_party/curl/include/curl/curlver.h`: 8.11.0-DEV at the moment of
  writing.
- **System libcurl**: the libcurl of the build host. pkg-config gives its
  version, its library directory and its dependencies.
- **Compatible OpenSSL**: an OpenSSL with which the bundled libcurl compiles.
  The build compiles a small program that reads the members of
  `ASN1_INTEGER` and `ASN1_BIT_STRING`. OpenSSL 4 makes these types
  incomplete, and a libcurl that reads them directly does not compile.

## Common check

Before a build selects the bundled libcurl, the build checks that the system
OpenSSL is compatible. The build finds the headers of OpenSSL with pkg-config.

- If the OpenSSL is not compatible, the build does not use the bundled
  libcurl. It uses the system libcurl, or it stops (see Static build and
  Dynamic build). When the build stops, the message gives the version of
  OpenSSL and says what to install or to update.
- If pkg-config gives no OpenSSL, the build considers the OpenSSL compatible.

## Static build

The static build is the build without the `dynamic_build` feature.

1. If the system OpenSSL is compatible, the build uses the bundled libcurl.
   The build shows no warning.
2. If the system OpenSSL is not compatible, the build uses the system
   libcurl, but only if its version is not older than the version of the
   bundled libcurl. The build shows a warning, here at the moment of writing:
   `using the system libcurl 8.23.0, the bundled one is not compatible
   with OpenSSL 4.1.1`.
3. If the system libcurl is older than the bundled libcurl or is not found,
   the build stops.

A libcurl that is older than the bundled libcurl is not acceptable in the
static build.

## Dynamic build

The dynamic build is the build with the `dynamic_build` feature.

- The build uses the system libcurl if its version is 8.4.0 or greater.
- Else the build uses the bundled libcurl, after the common check. Thus the
  build stops if the system libcurl is older than 8.4.0 and the system
  OpenSSL is not compatible.

## Linkage of the system libcurl

The build tries the static archive first and falls back to the shared
library:

- If `libcurl.a` exists, the build links it and puts its dependencies on the
  link line. The dependencies come from `pkg-config --static`.
- If `libcurl.a` does not exist, the build links `libcurl.so`. The binary
  needs this library and its dependencies at runtime.

This applies to two places:

- **The picodata binary in the static build.** The build looks for
  `libcurl.a` in the library directory that pkg-config gives, and links the
  archive itself. It does not put on the link line the libraries that
  picodata links already: libssl, libcrypto, zlib and zstd (libssl and
  libcrypto: see `openssl.md`).
- **Cmake of Tarantool.** `cmake/FindCURL.cmake` looks for `libcurl.a` first
  and for the shared library second, but only in a static build. It takes the
  dependencies of the archive from pkg-config. The module does not run when
  the build uses the bundled libcurl.

## Limits

- The selection runs only when cmake configures a new build directory. An
  existing build directory keeps its selection, and the checks do not run
  again. Remove `target/<profile>/build/tarantool-sys` to select again.
- The OpenSSL check knows one incompatibility: the incomplete ASN1 types of
  OpenSSL 4. Another incompatibility needs a line in the check program
  (`crates/tarantool-build/src/libcurl.rs`).
- The versions are compared as lists of numbers. A pre-release counts as its
  release: `8.11.0-DEV` is equal to `8.11.0`.
- The bundled build disables some protocols, for example `file`. The system
  libcurl has them, and `http.client` accepts them. The build does not
  restrict them.
