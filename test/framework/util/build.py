import functools
import json
import os
import shlex
import subprocess
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Optional

import pytest
import yaml  # type: ignore
from packaging.version import Version

from framework.log import log
from framework.util import (
    copy_plugin_library,
    eprint,
    should_perform_cargo_build,
)
from framework.util.git import project_git_version
from framework.util.path import project_plugins_path
from framework.util.version import VersionAlias

BinaryLookup = Callable[[Version], Path | None]


@functools.cache
def rustc_target_triple() -> str:
    """
    Rust compiler target triple, e.g. `x86_64-unknown-linux-gnu`.
    """
    rustc_command = ["rustc", "--print", "host-tuple"]
    rustc_output = subprocess.check_output(rustc_command, text=True)
    return rustc_output.strip()


def cargo_build_profile() -> str:
    """
    Cargo build profile, e.g. "dev".
    """
    return os.environ.get("BUILD_PROFILE", "dev")


def perform_cargo_build(enable_webui: bool = False) -> None:
    """
    Runs `cargo build` with specific flags.
    In most cases, ran before starting tests.

    NOTE: skipped if running in CI.
    """

    # NOTE: this makes the logs prettier - let it rest here.
    eprint("")

    if not should_perform_cargo_build():
        log.info("Skipping `cargo build` (SKIP_CARGO_BUILD or CI mode set).")
        return

    cargo_flags = ["--all"]  # this should be included for Makefile to work correctly
    if enable_webui:
        cargo_flags += ["--features", "webui"]

    profile = cargo_build_profile()
    make_command = [
        "make",
        f"CARGO_FLAGS={shlex.join(cargo_flags)}",
        f"build-{profile}",
    ]
    log.info(f"Running `{make_command}` command...")
    subprocess.check_call(make_command)


def _cargo_metadata_json(cwd: Optional[Path] = None) -> dict[str, Any]:
    """
    Returns the parsed JSON output from `cargo metadata` command. The command is
    invoked with `--frozen` and `--no-deps` flags so that it never touches the
    network or resolves transitive dependencies. The result is cached for the
    lifetime of the process. Note that it is not cached, because it is private
    and called only once, but Cargo output is very-very verbose, be careful.
    """
    metadata_command = [
        "cargo",
        "metadata",
        "--format-version=1",
        "--frozen",
        "--no-deps",
    ]
    raw_metadata = subprocess.check_output(metadata_command, cwd=cwd)
    return json.loads(raw_metadata)


@functools.cache
def cargo_build_path(cwd: Optional[Path] = None, build_profile: Optional[str] = None) -> Path:
    """
    Returns the directory where Cargo places build artifacts for the current profile.
    Note that When an ASan profile is active and `CARGO_BUILD_TARGET` is not set, the
    host target triple is inserted into the path to mirror the layout Cargo uses when
    flag `--target` is passed.
    """
    cargo_metadata_dict = _cargo_metadata_json(cwd=cwd)
    cargo_target_directory = Path(cargo_metadata_dict["target_directory"])

    # When `--target` or `CARGO_BUILD_TARGET` is set, cargo places artifacts
    # under target/<triple>/<profile>/ instead of target/<profile>/.
    cargo_build_target = os.environ.get("CARGO_BUILD_TARGET")
    if cargo_build_target is not None:
        cargo_target_directory /= cargo_build_target

    profile = build_profile or cargo_build_profile()
    build_profile_directory = "debug" if profile == "dev" else profile
    cargo_profile_directory = cargo_target_directory / build_profile_directory

    return cargo_profile_directory


def copy_testable_plugins() -> None:
    """
    Copy compiled test plugin shared libraries into the expected test fixture directories.
    Must be called after `perform_cargo_build` so that the compiled library already exists.
    """

    share_dir = project_plugins_path() / "share_dir"

    source_directory = cargo_build_path()
    plugin_destinations = [
        f"{share_dir}/testplug/0.1.0",
        f"{share_dir}/testplug/0.2.0",
        f"{share_dir}/testplug/0.3.0",
        f"{share_dir}/testplug/0.4.0",
        f"{share_dir}/testplug_small/0.1.0",
        f"{share_dir}/testplug_small_svc2/0.1.0",
        f"{share_dir}/testplug_w_migration/0.1.0",
        f"{share_dir}/testplug_w_migration_2/0.1.0",
        f"{share_dir}/testplug_w_migration/0.2.0",
        f"{share_dir}/testplug_w_migration/0.2.0_changed",
        f"{share_dir}/testplug_sdk/0.1.0",
        f"{share_dir}/testplug_listener/0.1.0",
        f"{share_dir}/testplug_custom_listener/0.1.0",
        f"{share_dir}/testplug_vinyl_tx_denial/0.1.0",
        f"{share_dir}/testplug_on_cluster_leader_change/0.1.0",
        f"{share_dir}/testplug_audit_write/0.1.0",
        f"{share_dir}/testplug_triggers/0.1.0",
    ]
    for destination_directory in plugin_destinations:
        copy_plugin_library(source_directory, destination_directory, "libtestplug")


def picodata_executable_path() -> Path:
    """
    Path to Picodata executable binary according to Cargo, e.g. `target/debug/picodata`.
    """
    return cargo_build_path() / "picodata"


@dataclass
class Executable:
    """
    This class handles the mapping between a semantic version and its physical
    location on the filesystem, providing mechanisms to resolve (locate) the
    binary and prepare it for execution in tests.
    """

    version: Version
    """
    The exact semantic version of this executable, typically derived from a git tag.
    """

    alias: VersionAlias | None = None
    """
    An optional logical label (e.g., 'CURRENT' or 'PREVIOUS_MINOR') assigned
    by the `Registry` to identify this version's role in upgrade scenarios.
    """

    path: Path | None = None
    """
    The filesystem path to the binary. This is initialized as `None` and
    populated once the executable is successfully resolved (located in $PATH).
    """

    binary_lookup: BinaryLookup = lambda _: None
    """
    Pure function mapping a version to its binary path (or `None`). Injected by
    the `Registry` so `resolve` does not touch $PATH directly. May be `None`
    when the executable was constructed with `path` already set (e.g. the
    locally built current version), in which case `resolve` is a no-op.
    """

    err_on_missing_binaries: bool = field(default=False, repr=False, compare=False)
    """
    When True, `resolve` raises `ValueError` if the binary cannot be located;
    when False, it triggers `pytest.skip` instead. Injected by the `Registry`
    from the value of `should_err_on_missing_binaries()` at construction time.
    """

    def resolve(self):
        """
        Locate the binary using `binary_lookup`. If the exact patch is missing,
        try `patch - 1` as a fallback (latest tagged patch may not be published
        as a binary yet). If still missing: raise `ValueError` when
        `err_on_missing_binaries` is True, otherwise `pytest.skip`.
        """
        if self.resolved:
            return

        path = self.binary_lookup(self.version)
        if path is not None:
            self.path = path
            return

        # The latest tagged patch isn't available as a binary yet
        # (e.g. `25.5.9` is tagged but only `25.5.8` is published),
        # try to get the previous patch as a fallback entry.
        #
        # This is fine because rolling tests cover minor or major upgrade paths, not
        # patch-specific behavior - those have dedicated tests with pinned versions.
        if self.version.micro > 1:
            fallback = Version(f"{self.version.major}.{self.version.minor}.{self.version.micro - 1}")
            path = self.binary_lookup(fallback)
            if path is not None:
                self.path = path
                self.version = fallback
                return

        message = f"'picodata-{self.version}' binary is required to test against {self.version}"
        if self.err_on_missing_binaries:
            raise ValueError(message)
        pytest.skip(message)

    @property
    def resolved(self) -> bool:
        """
        Whether the binary has been located on the filesystem.
        False until `Self.resolve` method is called successfully.
        """
        return self.path is not None

    @property
    def command(self) -> str:
        """
        Returns the path to executable as `str` instead of `Path`,
        as required by `subprocess`/`pexpected`-like APIs. Asserts
        that the executable is resolved (path to it is known).
        """
        assert self.resolved
        return str(self.path)

    @classmethod
    def current(cls):
        """
        Factory method to create an `Executable` instance representing the
        currently built version of the project in the Cargo workspace.
        """
        version = project_git_version()
        alias = VersionAlias.CURRENT
        path = picodata_executable_path()
        return Executable(version, alias, path)


ERROR_INJECTION_FEATURE = "error_injection"


@functools.cache
def _long_version_info(executable: str) -> dict:
    """
    YAML reported by `picodata -VV` of the given binary.
    """
    long_version = subprocess.check_output([executable, "-VV"], text=True)
    return yaml.safe_load(long_version)


@functools.cache
def cargo_features(executable: str) -> frozenset[str]:
    """
    Set of cargo features the given picodata binary was built with,
    as reported by `picodata -VV`.
    """
    features = _long_version_info(executable).get("cargo_features") or []
    return frozenset(features)


def has_debug_assertions(executable: str) -> bool:
    """
    Whether the given picodata binary was built with `debug_assertions`,
    as reported by `picodata -VV`.
    """
    cargo_cfg = _long_version_info(executable).get("cargo_cfg") or {}
    return "CARGO_CFG_DEBUG_ASSERTIONS" in cargo_cfg


def assert_error_injection_supported(executable: str, error: str) -> None:
    """
    Fail the test explicitly if `executable` was built without the
    `error_injection` cargo feature. Otherwise arming an injection is
    silently ignored (via `PICODATA_ERROR_INJECTION_*`) or fails with an
    obscure error (via `pico._inject_error`), and the test fails much
    later in a way which is hard to make sense of.
    """
    if ERROR_INJECTION_FEATURE in cargo_features(executable):
        return

    raise AssertionError(
        f"cannot arm error injection '{error}': '{executable}' is built without the "
        f"'{ERROR_INJECTION_FEATURE}' cargo feature. Rebuild picodata with it enabled, "
        f"e.g. `make build-dev` or `cargo build --features {ERROR_INJECTION_FEATURE}`."
    )


def skip_unless_debug_tarantool(executable: str | Path) -> None:
    """
    Skip the test unless `executable` bundles a Debug build of the tarantool
    core: the WAL injections (e.g. ERRINJ_WAL_DELAY, ERRINJ_SYNC_WAL_DELAY)
    live under NDEBUG and are inert in other builds, so a test relying on
    them would be vacuous. Works on the binary alone, so a test can check it
    before deploying anything.
    """
    tarantool = _long_version_info(executable).get("tarantool") or {}
    if tarantool.get("build_profile") != "Debug":
        pytest.skip("WAL injections need a build with the debug_tarantool feature")
