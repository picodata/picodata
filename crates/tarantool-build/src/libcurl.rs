//! Selection of libcurl: the bundled one or the system one. The rules are in
//! `doc/dev/deps/curl.md`: keep that document equal to this code.

use build_rs_helpers::{cargo, pkg_config, rustc};
use std::{path::PathBuf, process::Command};

/// The file that has the version of the bundled libcurl.
const BUNDLED_VERSION_FILE: &str = "tarantool-sys/third_party/curl/include/curl/curlver.h";

/// A program that compiles only if the OpenSSL is compatible with the
/// bundled libcurl. The bundled libcurl reads the members of ASN1_INTEGER
/// and ASN1_BIT_STRING directly, and OpenSSL 4 makes these types incomplete.
const OPENSSL_PROBE: &str = r#"
#include <openssl/asn1.h>
int probe(const ASN1_INTEGER *serial, const ASN1_BIT_STRING *signature)
{
    return serial->type == V_ASN1_NEG_INTEGER ?
           serial->length + (int) signature->data[0] : 0;
}
"#;

/// The static build of picodata links these libraries already. A static
/// system libcurl takes their symbols from them.
const LIBRARIES_ALREADY_LINKED: &[&str] = &["ssl", "crypto", "z", "zstd"];

/// Select libcurl for the static build. Return `true` if the build must use
/// the system libcurl.
pub fn use_system() -> bool {
    // The selection has an effect only when the build script configures a
    // new build directory. The pkg-config environment variables do not need
    // to start the build script again.
    let Some(openssl) = incompatible_openssl() else {
        return false;
    };

    let Some(bundled) = bundled_version() else {
        panic!(
            "cannot read the version of the bundled libcurl from {BUNDLED_VERSION_FILE}, \
             and the bundled libcurl is not compatible with OpenSSL {openssl} of the system"
        );
    };

    let system = pkg_config()
        .env_metadata(false)
        .probe("libcurl")
        .ok()
        .map(|library| library.version)
        .filter(|version| !version.is_empty());
    let problem = match system {
        Some(version) if numbers(&version) >= numbers(&bundled) => {
            cargo::warning!(
                "using the system libcurl {version}, \
                 the bundled one is not compatible with OpenSSL {openssl}"
            );
            return true;
        }
        Some(version) => format!("the system libcurl {version} is older than it"),
        None => "there is no system libcurl".to_owned(),
    };
    panic!(
        "the bundled libcurl {bundled} is not compatible with OpenSSL {openssl} of \
         the system, and {problem}. Install a newer libcurl on the system, or update \
         the bundled libcurl."
    );
}

/// Stop the build if the bundled libcurl is not compatible with the OpenSSL
/// of the system. Call it before the selection of the bundled libcurl.
pub fn check_bundled() {
    if let Some(openssl) = incompatible_openssl() {
        panic!(
            "the bundled libcurl is not compatible with OpenSSL {openssl} of the system. \
             Install libcurl 8.4.0 or newer on the system, or update the bundled \
             libcurl."
        );
    }
}

/// Link the system libcurl: the static archive if the system has it, or else
/// the shared library.
pub fn link_system() {
    let archive = system_archive();
    let libraries = pkg_config()
        .env_metadata(false)
        .statik(true)
        .probe("libcurl")
        .ok();
    let (Some(archive), Some(libraries)) = (archive, libraries) else {
        rustc::link_lib_dynamic("curl");
        return;
    };

    // A static archive needs its dependencies on the link line.
    rustc::link_search(archive.parent().unwrap());
    rustc::link_lib_static("curl");
    for path in &libraries.link_paths {
        rustc::link_search(path);
    }
    for library in &libraries.libs {
        if library != "curl" && !LIBRARIES_ALREADY_LINKED.contains(&library.as_str()) {
            rustc::link_lib_dynamic(library);
        }
    }
}

/// Read the version of the bundled libcurl from its header.
fn bundled_version() -> Option<String> {
    let contents = std::fs::read_to_string(BUNDLED_VERSION_FILE).ok()?;
    contents.lines().find_map(|line| {
        let version = line
            .strip_prefix("#define LIBCURL_VERSION ")?
            .trim()
            .trim_matches('"');
        (!version.is_empty()).then(|| version.to_owned())
    })
}

/// Divide a version into its numbers: `8.11.0-DEV` becomes `[8, 11, 0]`.
fn numbers(version: &str) -> Vec<u64> {
    version
        .split(['.', '-', '~'])
        .map_while(|part| part.parse().ok())
        .collect()
}

/// The static archive of the system libcurl, if the system has it: pkg-config
/// gives the directory of its libraries.
fn system_archive() -> Option<PathBuf> {
    let output = Command::new(std::env::var("PKG_CONFIG").unwrap_or("pkg-config".to_owned()))
        .args(["--variable=libdir", "libcurl"])
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let archive = PathBuf::from(String::from_utf8(output.stdout).ok()?.trim()).join("libcurl.a");
    archive.exists().then_some(archive)
}

/// Return the version of the OpenSSL of the system if it is not compatible
/// with the bundled libcurl. Return `None` if it is compatible, or if
/// pkg-config does not tell where the OpenSSL of the system is.
fn incompatible_openssl() -> Option<String> {
    let openssl = pkg_config().env_metadata(false).probe("openssl").ok()?;

    let source = cargo::get_out_dir().join("libcurl_openssl_probe.c");
    std::fs::write(&source, OPENSSL_PROBE).unwrap();
    let mut build = cc::Build::new();
    build
        .file(source)
        .cargo_metadata(false)
        .cargo_warnings(false);
    for path in &openssl.include_paths {
        build.include(path);
    }
    build
        .try_compile_intermediates()
        .err()
        .map(|_| openssl.version)
}

#[cfg(test)]
mod tests {
    use super::numbers;

    /// The numbers are compared from left to right. A pre-release has the
    /// numbers of its release.
    #[test]
    fn compare_versions() {
        let bundled = numbers("8.11.0-DEV");
        for not_older in ["8.11.0-DEV", "8.11.0", "8.11.1-DEV", "8.23", "9"] {
            assert!(numbers(not_older) >= bundled, "{not_older}");
        }
        for older in ["8.10.1", "8.10.1-241", "7.88.1", "8"] {
            assert!(numbers(older) < bundled, "{older}");
        }
    }
}
