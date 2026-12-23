import io
import json
import os
import re
import psycopg
import shutil
import sys
import time
import threading
import random
from packaging.version import Version
from http.server import BaseHTTPRequestHandler, HTTPServer
import requests
from prometheus_client.parser import text_string_to_metric_families
from prometheus_client import Metric

import yaml as yaml_lib  # type: ignore
import pytest
import signal
import subprocess
import msgpack  # type: ignore
from random import randint
from functools import reduce
from typing import (
    Any,
    Callable,
    Dict,
    Generator,
    List,
    Literal,
    Optional,
    Tuple,
    Type,
)
from contextlib import contextmanager, suppress
from dataclasses import dataclass, field
import tarantool
from tarantool.error import (  # type: ignore
    tnt_strerror,
    DatabaseError,
)
from multiprocessing import Queue
from pathlib import Path

from framework import ldap
import logging
from framework.log import log
from framework.pgwire import PgClient, PgStorage
from framework.port_distributor import PortDistributor
from framework.util.build import copy_testable_plugins
from framework.registry import get_or_make_registry
from framework.registry import Registry
from framework.util.build import Executable
from framework.util.build import perform_cargo_build
from framework.util.build import picodata_executable_path
from framework.util.build import assert_error_injection_supported
from framework.util.git import project_git_version
from framework.util.path import project_root_path
from framework.util.version import ExecutableVersion
from framework.util.version import parse_version_exc
from framework.util.asan import get_configured_asan_exit_code
from framework.util import BASE_HOST
from framework.util import ExpectedError
from framework.util import is_in_ci

pytest_plugins = "framework.sqltester"

# Teach the tarantool msgpack unpacker how to decode native JSON values
# (MP_JSON, ext type 20). The upstream driver ships decoders for decimal, uuid,
# datetime and friends, but not json, so a bare `SELECT <json column>` would
# otherwise raise NotImplementedError. The MP_JSON payload is just the msgpack
# encoding of the json value itself, so we decode it into the corresponding
# python object, mirroring what psycopg does for json over pgproto.
_MP_JSON_EXT_CODE = 20


def _decode_mp_json(data, unpacker=None):
    return msgpack.unpackb(data, raw=False)


tarantool.msgpack_ext.unpacker.decoders[_MP_JSON_EXT_CODE] = _decode_mp_json  # type: ignore


def create_legacy_map_table(instance, name: str, space_id: int, column: str) -> None:
    """Create a table with a `map`-typed column, mirroring a legacy `json`
    column that predates the native json type (persisted as `field_type =
    "map"`). The SQL grammar has no user-facing `map` type, so the table is
    created through the internal DDL path."""
    instance.propose_create_space(
        dict(
            id=space_id,
            name=name,
            format=[
                dict(name="id", type="integer", is_nullable=False),
                dict(name=column, type="map", is_nullable=True),
            ],
            primary_key=[dict(field="id")],
            distribution=dict(kind="global"),
            engine="memtx",
            owner=0,
        ),
    )


# ---------------------------------------------------------------------------
# Timeout scaling for slow environments (e.g. ASan-instrumented builds)
# ---------------------------------------------------------------------------
# Set TIMEOUT_SCALE_FACTOR > 1 to proportionally increase all timeouts.
# sanitizer.py sets this to 5 by default for ASan runs.

TIMEOUT_SCALE = float(os.getenv("TIMEOUT_SCALE_FACTOR", "1"))

# ---------------------------------------------------------------------------
# Test deadline tracking for Retriable / log_crawler
# ---------------------------------------------------------------------------
# pytest-timeout kills tests via SIGALRM after `timeout` seconds (see
# pytest.ini). Retriable loops and log_crawler.wait_matched() use this
# deadline instead of hard-coded timeouts so that:
#   1. Developers don't have to guess CI timings when writing tests.
#   2. Every retry loop is bounded by the test's own lifetime.
#
# The autouse fixture below stores the deadline; get_test_deadline()
# returns it.  Outside a test (e.g. during module-level collection)
# the fallback is 120 s from "now".

_test_deadline: float | None = None
_DEFAULT_TIMEOUT = int(120 * TIMEOUT_SCALE)  # seconds — fallback when not inside a test


def get_test_deadline() -> float:
    """Return the monotonic-clock deadline for the current test."""
    if _test_deadline is not None:
        return _test_deadline
    return time.monotonic() + _DEFAULT_TIMEOUT


@pytest.fixture(autouse=True)
def _set_test_deadline(request):
    global _test_deadline
    timeout = request.config.getini("timeout")
    if timeout:
        timeout = float(timeout)
    else:
        timeout = _DEFAULT_TIMEOUT
    # Per-test marker overrides the global setting.
    marker = request.node.get_closest_marker("timeout")
    if marker and marker.args:
        timeout = float(marker.args[0])
    _test_deadline = time.monotonic() + timeout
    yield
    _test_deadline = None


# From raft.rs:
# A constant represents invalid id of raft.
# pub const INVALID_ID: u64 = 0;
INVALID_RAFT_ID = 0
METRICS_PORT = 7500

MAX_LOGIN_ATTEMPTS = 4
PICO_SERVICE_ID = 32

# Environment variables with this prefix arm the corresponding error injection,
# see `error_injection::set_from_env` in src/error_injection.rs.
ERROR_INJECTION_ENV_PREFIX = "PICODATA_ERROR_INJECTION_"

CLI_TIMEOUT = int(10 * TIMEOUT_SCALE)  # seconds
# For a picodata process to run to a terminal state (exit or graceful shutdown).
PROCESS_EXIT_TIMEOUT = int(10 * TIMEOUT_SCALE)  # seconds
DEFAULT_RPC_TIMEOUT = 10  # seconds — default for call/eval/sql, scaled in Instance.connect

TOO_LONG_FOR_LOGS = 512

WAIT_ONLINE_TIMEOUT = int(os.getenv("WAIT_ONLINE_TIMEOUT") or int(30 * TIMEOUT_SCALE))
SSL_DIR = Path(os.path.realpath(__file__)).parent / "ssl_certs"


# Note: our tarantool.error.tnt_strerror only knows about first 113 error codes..
class ErrorCode:
    Loading = 116
    Other = 10000
    NotALeader = 10001
    StorageCorrupted = 10002
    TermMismatch = 10003
    RaftLogUnavailable = 10004
    RaftLogCompacted = 10005
    CasNoSuchRaftIndex = 10006
    CasConflictFound = 10007
    CasEntryTermMismatch = 10008
    CasTableNotAllowed = 10009
    CasInvalidOpKind = 10010
    NoSuchService = 10011
    ServiceNotStarted = 10012
    ServicePoisoned = 10013
    ServiceNotAvailable = 10014
    WrongPluginVersion = 10015
    NoSuchInstance = 10016
    NoSuchReplicaset = 10017
    LeaderUnknown = 10018
    PluginError = 10019
    InstanceExpelled = 10020
    ReplicasetExpelled = 10021
    InstanceUnavaliable = 10022
    CasTableNotOperable = 10023
    Uninitialized = 10024
    ExpelNotAllowed = 10025
    CasConfigNotAllowed = 10026
    RaftProposalDropped = 10027
    SbroadError = 10028
    RaftSnapshotReadViewNotAvailable = 10029
    LocalSchemaNotUpToDate = 10030
    ReplicationBroken = 10031
    JwtExpired = 10032
    JwtInvalid = 10033

    # Make sure this matches this list in
    # picodata_plugin::error_code::ErrorCode::is_retriable_for_cas
    retriable_for_cas = set(
        (
            "LeaderUnknown",
            "NotALeader",
            "TermMismatch",
            "RaftLogCompacted",
            "RaftLogUnavailable",
            "CasEntryTermMismatch",
            "CasConflictFound",
            "RaftProposalDropped",
        )
    )

    @classmethod
    def is_retriable_for_cas(cls, code):
        error_name = None
        match code:
            case str(name):
                error_name = name
            case int(value):
                error_name = cls.to_string(value)
            case _:
                raise ValueError(f"str or int expected, got {code}: {type(code)}")
        return error_name in cls.retriable_for_cas

    @classmethod
    def to_string(cls, code):
        for k, v in cls.__dict__.items():
            if v == code:
                return k


def assert_starts_with(actual_string: str | bytes, expected_prefix: str | bytes):
    """Using this function results in a better pytest output in case of assertion failure."""
    assert actual_string[: len(expected_prefix)] == expected_prefix


def shorten_expr_for_log(expr: str) -> str:
    expr = expr.strip()
    head, *tail = expr.split("\n", maxsplit=1)
    if tail and tail[0].strip():
        return head + "..."

    return head


def clamp_for_logs(*args):
    args_string = f"{args}"
    if len(args_string) > TOO_LONG_FOR_LOGS:
        return args_string[:TOO_LONG_FOR_LOGS] + "..."

    return args_string


def _apply_timeout_scale_factor(config: pytest.Config):
    """
    Scale pytest-timeout value by TIMEOUT_SCALE_FACTOR if --timeout wasn't
    explicitly passed on command line. Used for ASan runs where tests are slower.
    """
    scale_factor_str = os.environ.get("TIMEOUT_SCALE_FACTOR")
    if not scale_factor_str:
        return

    # Check if --timeout was passed on command line
    for arg in sys.argv:
        if arg.startswith("--timeout"):
            return

    scale_factor = float(scale_factor_str)
    ini_timeout = config.getini("timeout")
    if ini_timeout:
        scaled = float(ini_timeout) * scale_factor
        config._inicache["timeout"] = str(scaled)
        log.info(f"Scaled timeout by {scale_factor}: {ini_timeout} -> {scaled}")


def get_pytest_timeout(config: pytest.Config) -> float:
    """Per-test timeout from pytest-timeout as a number, not the raw ini string."""
    return float(config.getini("timeout"))


def pytest_addoption(parser: pytest.Parser):
    parser.addoption(
        "--with-flamegraph",
        action="store_true",
        default=False,
        help="Whether gather flamegraphs or not (for benchmarks only)",
    )
    parser.addoption(
        "--with-webui",
        action="store_true",
        default=False,
        help="Whether to run Web UI tests",
    )
    parser.addoption(
        "--base-port",
        type=int,
        action="store",
        default=3303,  # 3301 and 3302 are needed for backwards compat tests
        help="Base socket port which determines the range of ports used for picodata instances spawned for testing.",  # noqa: E501
    )
    parser.addoption(
        "--random-seed",
        action="store",
        type=int,
        default=None,
        help="Seed for Python's `random` module",
    )
    parser.addoption(
        "--collect-required-rolling-versions",
        action="store_true",
        default=False,
        help="Write the list of collected software versions required for rolling upgrade to `required_rolling_versions.txt` file",  # noqa: E501
    )
    parser.addoption(
        "--update-sql-snapshots",
        action="store_true",
        default=False,
        help="Update EXPECTED in sql tests (test/int/sql et al)",
    )
    parser.addoption(
        "--update-sql-test-matrix",
        action="store_true",
        default=False,
        help="Rewrite the `-- TEST-MATRIX:` header of sql (test/int/sql et al)) tests to every config",
    )
    parser.addoption(
        "--list-sql-test-matrix",
        action="store_true",
        default=False,
        help="Print the configs `-- TEST-MATRIX:` of sql (test/int/sql et al) tests accepts and exit",
    )
    parser.addoption(
        "--skip-asan",
        action="store_true",
        default=False,
        help="Skip tests marked with @pytest.mark.skip_asan (for sanitizer runs)",
    )


def pytest_configure(config: pytest.Config):
    """
    Pytest hook called once per session before test collection.
    Seeds global random module here (e.g., not in session fixture) because:
    - Called before any fixtures are collected or tests imported.
    - Ensures determinism for tests using `random` during module import.
    - Runs once even with `pytest-xdist` parallel workers.
    """
    random_seed(config)
    _apply_timeout_scale_factor(config)


def pytest_report_header(config: pytest.Config):
    """
    Hook that adds custom info to the test session header.
    Used by `pytest` directly.
    """
    # NOTE: the effective seed is derived at runtime and set at `random_seed`
    # function. Since CLI options cannot be mutated after parsing, we retrieve
    # it from custom attribute on the `pytest.Config` object, which was set in
    # `random_seed` function, respectively.
    seed = getattr(config, "random_seed", None)
    assert seed is not None, "seed should be set"
    return f"rng seed: {seed}"


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]):
    # https://docs.pytest.org/en/7.4.x/how-to/writing_hook_functions.html
    # https://docs.pytest.org/en/7.4.x/example/simple.html#control-skipping-of-tests-according-to-command-line-option

    with_webui = config.getoption("--with-webui")
    if not with_webui:
        skip_webui = pytest.mark.skip(reason="run: pytest --with-webui")

    skip_asan = config.getoption("--skip-asan")

    collect_versions = config.getoption("--collect-required-rolling-versions")
    if collect_versions:
        collected_versions = set()

    for item in items:
        if not with_webui and "webui" in item.keywords:
            item.add_marker(skip_webui)

        if "skip_asan" in item.keywords:
            marker = next(item.iter_markers(name="skip_asan"))
            reason = marker.args[0] if marker.args else None
            if not reason:
                raise pytest.UsageError(f"{item.nodeid}: @pytest.mark.skip_asan requires a reason string")
            if skip_asan:
                item.add_marker(pytest.mark.skip(reason=f"ASan: {reason}"))

        if collect_versions:
            for marker in item.iter_markers(name="required_rolling_versions"):
                required_versions = marker.kwargs.get("versions", [])
                collected_versions.update(required_versions)

    if collect_versions:
        setattr(config, "required_rolling_versions", collected_versions)


# A replica can hang during bootstrap in any cluster test, see
# https://git.picodata.io/core/picodata/-/work_items/3009.
_BOOTSTRAP_RETRY = pytest.mark.flaky(
    reruns=3, only_rerun=r"^NetworkError: \(116, .*Instance bootstrap hasn't finished yet"
)


def pytest_collection_finish(session: pytest.Session):
    # Apply the default after -m selection. A global --only-rerun would
    # also restrict tests that already have their own flaky marker.
    if not is_in_ci() or session.config.option.usepdb:
        return

    for item in session.items:
        if item.get_closest_marker("flaky") is None:
            item.add_marker(_BOOTSTRAP_RETRY)


def pytest_terminal_summary(terminalreporter, exitstatus: pytest.ExitCode, config: pytest.Config):
    if config.getoption("--collect-required-rolling-versions"):
        registry: Registry = get_or_make_registry()

        versions: set[str] = set()
        aliases: set[ExecutableVersion] = getattr(config, "required_rolling_versions", set())
        for alias in aliases:
            executable = registry.get(alias, resolve=False)
            if executable is None:
                continue

            version = executable.version
            if version != project_git_version():
                versions.add(str(version))

        collected = list(versions)
        collected.sort(reverse=True)

        message = f"collected versions for rolling upgrade tests: [{', '.join(collected)}]"
        terminalreporter.write_line(message)

        line = "\n".join(collected)
        path = project_root_path() / "required_rolling_versions.txt"
        with open(path, "w") as file:
            file.write(line)


@pytest.fixture(scope="session")
def port_distributor(xdist_worker_number: int, pytestconfig) -> PortDistributor:
    assert isinstance(xdist_worker_number, int)
    assert xdist_worker_number >= 0
    global_base_port = pytestconfig.getoption("--base-port")

    ports_per_worker = (32768 - global_base_port) // int(os.environ.get("PYTEST_XDIST_WORKER_COUNT", "1"))
    worker_base_port = global_base_port + xdist_worker_number * ports_per_worker

    worker_max_port = worker_base_port + ports_per_worker

    return PortDistributor(start=worker_base_port, end=worker_max_port)


@pytest.fixture(scope="session")
def delay(pytestconfig):
    return pytestconfig.getoption("--delay")


@pytest.fixture(scope="session")
def with_flamegraph(pytestconfig):
    return bool(pytestconfig.getoption("--with-flamegraph"))


@pytest.fixture(scope="session")
def xdist_worker_number(worker_id: str) -> int:
    """
    Identify xdist worker by an integer instead of a string.
    This is used for parallel testing.
    See also: https://pypi.org/project/pytest-xdist/
    """

    if worker_id == "master":
        return 0

    match = re.fullmatch(r"gw(\d+)", worker_id)
    assert match, f"unexpected worker id: {worker_id}"

    return int(match.group(1))


def random_seed(config: pytest.Config):
    """
    Seed Python's global `random` module once per pytest session using a
    time-based value (microseconds since the Unix epoch).

    This makes all randomness within the test session reproducible *if* the
    logged seed is reused, while still providing variability between runs.

    Note that, all tests importing `random` will share this state, but
    this does not affect other RNGs like `numpy.random`, etc.

    Also note, that this function is not idempotent, as it just generates a
    random seed: it cannot be used to retrieve a seed which was set for the
    current testing session; use `pytest.Config` object from `pytestconfig`
    fixture of `pytest` with `pytestconfig.getoption` method to do so.
    """
    seed = config.getoption("--random-seed")
    if seed is None:
        seed = int(time.time() * 1000000)
    random.seed(seed)

    # NOTE: the effective seed is derived at runtime and needs to be accessible
    # from other pytest hooks (i.e., `pytest_report_header`). Since CLI options
    # cannot be mutated after parsing, we store the resolved seed as a custom
    # attribute on the `pytest.Config` object.
    setattr(config, "random_seed", seed)


class TarantoolError(Exception):
    """
    Raised when Tarantool responds with an IPROTO_ERROR.
    """

    pass


class ReturnError(Exception):
    """
    Raised when Tarantool returns `nil, err`.
    """

    pass


class MalformedAPI(Exception):
    """
    Raised when Tarantool returns some data (IPROTO_OK),
    but it's neither `return value` nor `return nil, err`.

    The actual returned data is contained in `self.args`.
    """

    pass


def is_caused_by_timeout(e: BaseException) -> bool:
    """
    Check if there's a `TimeoutError` somewhere in the cause-chain of this exception.
    """
    if isinstance(e, TimeoutError):
        return True

    if not e.__context__:
        return False

    return is_caused_by_timeout(e.__context__)


def normalize_net_box_result(func):
    """
    Convert lua-style responses to be more python-like.
    This also fixes some of the connector API inconveniences.
    """

    def inner(*args, **kwargs):
        try:
            result = func(*args, **kwargs)
        except DatabaseError as exc:
            if is_caused_by_timeout(exc):
                raise TimeoutError from exc

            if getattr(exc, "errno", None):
                # Error handling in Tarantool connector is awful.
                # It wraps NetworkError in DatabaseError.
                # We, instead, convert it to a native OSError.
                strerror = os.strerror(exc.errno)
                raise OSError(exc.errno, strerror) from exc

            source_location = None
            if exc.extra_info:
                source_location = f"{exc.extra_info.file}:{exc.extra_info.line}"

            match exc.args:
                case (int(code), arg):
                    # Error handling in Tarantool connector is awful.
                    # It returns error codes as raw numbers.
                    # Here we format them for easier use in pytest assertions.
                    error_info = tnt_strerror(code)
                    match error_info:
                        case (str(error_type), _):
                            code_or_name = error_type
                        case "UNDEFINED":
                            code_or_name = ErrorCode.to_string(code)
                    if not code_or_name:
                        code_or_name = code
                    raise TarantoolError(code_or_name, arg, source_location) from exc

                case _:
                    raise exc from exc

        # This is special case for Connection.__init__
        if result is None:
            return

        # This is special case for non-SELECT or non-VALUES IPROTO_EXECUTE requests
        if hasattr(result, "affected_row_count") and result.data is None:
            return {"row_count": result.affected_row_count}

        match result.data:
            case []:
                return None
            case [x] | [x, None]:
                return x
            case [None, err]:
                raise ReturnError(err)
            case [*args]:  # type: ignore
                raise MalformedAPI(*args)
            case _:
                raise RuntimeError("unreachable")

    return inner


@dataclass
class KeyPart:
    fieldno: int
    type: str
    is_nullable: bool = False

    def __str__(self):
        is_nullable = "true" if self.is_nullable else "false"
        return """{{ fieldno = {}, type = "{}", is_nullable = {} }}""".format(self.fieldno, self.type, is_nullable)


@dataclass
class KeyDef:
    parts: list[KeyPart]

    def __str__(self):
        parts = ", ".join(str(part) for part in self.parts)
        return """{{ {} }}""".format(parts)


def find_routed_pk(instance, *, is_local: bool, start: int = 1, stop: int = 512) -> int:
    key_def = KeyDef([KeyPart(1, "integer", True)])
    for pk in range(start, stop):
        bucket_id = instance.bucket_id((pk,), key_def)
        info = instance.eval(
            f"""
                local router = pico.router["default"]
                return router:callro({bucket_id}, ".proc_instance_info")
            """
        )
        if (info["name"] == instance.name) == is_local:
            return pk

    kind = "local" if is_local else "remote"
    raise AssertionError(f"failed to find a {kind} pk")


class CasRange:
    # FIXME: these values are associated with the class, not the object.
    # All objects have access to the same variables
    key_min = dict(kind="unbounded", key=None)
    key_max = dict(kind="unbounded", key=None)
    repr_min = "unbounded"
    repr_max = "unbounded"
    table = None

    def __repr__(self):
        return f"CasRange({self.repr_min}, {self.repr_max})"

    def __init__(self, table=None, gt=None, ge=None, lt=None, le=None, eq=None):
        """
        Creates a CasRange from the specified bounds.

        To specify a range for exactly one key use only: `eq`.
        Example: `CasRange(eq=1) # [1,1]`

        To specify a range between lower and upper bound use:
        1. `gt` - greater then - an exclusive lower bound
        2. `ge` - greater or equal - an inclusive lower bound
        3. `lt` - less then - an exclusive upper bound
        4. `le` - less or equal - an inclusive upper bound
        Example: `CasRange(ge=1, lt=3) # [1,3)`

        If only one lower or upper bound is specified, the other bound will be assumed `unbounded`.
        Example: `CasRange(ge=1) # [1, +infinity)`
        """
        self.table = table
        if gt is not None:
            self.key_min = dict(kind="excluded", key=(gt,))
            self.repr_min = f'gt="{gt}"'
        if ge is not None:
            self.key_min = dict(kind="included", key=(ge,))
            self.repr_min = f'ge="{ge}"'

        if lt is not None:
            self.key_max = dict(kind="excluded", key=(lt,))
            self.repr_max = f'lt="{lt}"'
        if le is not None:
            self.key_max = dict(kind="included", key=(le,))
            self.repr_max = f'le="{le}"'
        if eq is not None:
            self.key_min = dict(kind="included", key=(eq,))
            self.key_max = dict(kind="included", key=(eq,))
            self.repr_min = f'ge="{eq}"'
            self.repr_max = f'le="{eq}"'


class ColorCode:
    Grey = "\x1b[30m"
    Red = "\x1b[31m"
    Green = "\x1b[32m"
    Yellow = "\x1b[33m"
    Blue = "\x1b[34m"
    Magenta = "\x1b[35m"
    Cyan = "\x1b[36m"
    White = "\x1b[37m"
    IntenseGrey = "\x1b[30;1m"
    IntenseRed = "\x1b[31;1m"
    IntenseGreen = "\x1b[32;1m"
    IntenseYellow = "\x1b[33;1m"
    IntenseBlue = "\x1b[34;1m"
    IntenseMagenta = "\x1b[35;1m"
    IntenseCyan = "\x1b[36;1m"
    IntenseWhite = "\x1b[37;1m"
    Reset = "\x1b[0m"


class ProcessDead(Exception):
    pass


class NotALeader(Exception):
    pass


@dataclass
class GovernorProgress:
    """A governor step_counter reading tagged with the instance it came from.

    step_counter is only meaningful relative to another reading taken from
    the same instance: it's reset when that instance's process restarts, and
    unrelated counters can coincidentally collide or diverge for reasons that
    have nothing to do with actual progress.
    """

    leader: "Instance"
    step_counter: int


class ReplicationBroken(AssertionError):
    pass


class CommandFailed(Exception):
    def __init__(self, stdout, stderr):
        self.stdout = maybe_decode_utf8(stdout)
        self.stderr = maybe_decode_utf8(stderr)


class GracefulShutdownTimedOut(Exception):
    def __init__(self, instance: "Instance", timeout: int):
        self.instance = instance
        self.timeout = timeout


def maybe_decode_utf8(s: bytes) -> str | bytes:
    try:
        return s.decode()
    except UnicodeDecodeError:
        return s


class Retriable:
    """A utility class for handling retries.

    Example:

        def guess_fizzbuzz():
            x = random.randint(1, 20)
            assert x % 3 == 0
            assert x % 5 == 0
            return x

        fizzuzz = Retriable().call(guess_fizzbuzz)

    It calls `guess_fizzbuzz` function repeatedly until it succeeds or
    the current test's pytest-timeout deadline is reached. The calling
    rate is limited by 5 times a second.

    By default it suppresses and retries all exceptions subclassed
    from `Exception` type, except those specified in `fatal` parameter.
    """

    def __init__(
        self,
        fatal: Type[Exception] | Tuple[Type[Exception], ...] = ProcessDead,
        fatal_predicate: Callable[[Exception], bool] = lambda x: False,
    ) -> None:
        """
        Build the retriable call context

        Args:
            fatal (Exception | Tuple[Exception, ...], default=()):
                unsuppressed exception class or a tuple of classes
                that should never be retried.
        """

        now = time.monotonic()
        self.deadline = get_test_deadline()
        self.retry_period = 0.05
        self.max_retry_period = 2.0
        self.next_retry = now
        self.fatal = fatal
        self.fatal_predicate = fatal_predicate

    def call(self, func, *args, **kwargs):
        """
        Calls a function repeatedly until it succeeds
        or timeout expires.
        """
        while self._next_try():
            try:
                log.info(f"Retriable.call {func.__name__}", stacklevel=2)
                return func(*args, **kwargs)
            except self.fatal as e:
                raise e from e
            except Exception as e:
                log.info(f"got retriable exception: {e}", stacklevel=2)
                if self.fatal_predicate(e):
                    raise e from e
                now = time.monotonic()
                if now > self.deadline:
                    raise e from e

    def _next_try(self) -> bool:
        """
        Suspend execution until it's time to make the next attempt.

        Raises:
            AssertionError: if timeout expired. This usually shouldn't
            be a case as `next_try` usually preceeds with `suppress`
            which does the same check.
        """

        now = time.monotonic()
        assert now <= self.deadline, "timeout"

        if now < self.next_retry:
            time.sleep(self.next_retry - now)
            now = time.monotonic()

        self.next_retry = now + self.retry_period
        self.retry_period = min(self.retry_period * 1.5, self.max_retry_period)
        return True


OUT_LOCK = threading.Lock()


class Connection(tarantool.Connection):  # type: ignore
    @normalize_net_box_result
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)

    @normalize_net_box_result
    def call(self, func_name, *args, on_push=None, on_push_ctx=None):
        return super().call(func_name, *args, on_push=on_push, on_push_ctx=on_push_ctx)

    @normalize_net_box_result
    def eval(self, expr, *args, on_push=None, on_push_ctx=None):
        return super().eval(expr, *args, on_push=on_push, on_push_ctx=on_push_ctx)

    @normalize_net_box_result
    def execute(self, query, params=None):
        return super().execute(query, params)

    def sql(self, sql: str, *params, options=None, sudo=False) -> dict[str, list]:
        """Run SQL query and return result"""
        if sudo:
            old_euid = self.eval(
                """
                local before = box.session.euid()
                box.session.su('admin')
                return before
                """
            )

        options = options or {}
        try:
            result = self.call(
                ".proc_sql_dispatch",
                sql,
                params,
            )[0]
        finally:
            if sudo:
                self.eval("box.session.su(...)", old_euid)

        return result


# Check whether error can be caused by instance crash.
# For example, `auth attempts limit exceeded` can't
# be cause of instance crash.
def can_cause_fail(error: Exception):
    if isinstance(error, TarantoolError):
        # FIXME after some tarantool errors there still may be a crash, we
        # should gather some statistics and update this with more conditions
        return False

    if not isinstance(error, DatabaseError):
        return True

    error_code = error.args[0].code

    # 47: ("ER_PASSWORD_MISMATCH", "Incorrect password supplied for user '%s'")
    if error_code == 47:
        return False

    # 32: ("ER_PROC_LUA", "%s")
    if error_code == 32:
        # Picodata tracks auth attempts in custom lua hook
        if error.args[0].message == "Maximum number of login attempts exceeded":
            return False

    return True


UUID_RE = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")


def sql_literal(v) -> str:
    """SQL literal of a Python value; a string of digits is a DECIMAL and a
    string in the UUID form is a UUID."""
    if v is None:
        return "NULL"
    if isinstance(v, bool):
        return "TRUE" if v else "FALSE"
    if isinstance(v, str):
        if re.fullmatch(r"\d+(\.\d+)?", v):
            return v
        if UUID_RE.fullmatch(v):
            return f"'{v}'::uuid"
        return f"'{v}'"
    return repr(v)


@dataclass
class Instance:
    executable: Executable
    cwd: str
    color_code: str

    share_dir: str | None = None
    cluster_name: str | None = None
    _instance_dir: Path | None = None
    _backup_dir: Path | None = None
    _log_file: Path | None = None
    peers: list[str] = field(default_factory=list)
    host: str | None = None
    port: int | None = None

    pg_host: str | None = None
    pg_port: int | None = None
    pg_ssl: bool | None = None
    pg_ssl_cert_file: str | None = None
    pg_ssl_key_file: str | None = None
    pg_ssl_ca_file: str | None = None
    http_host: str | None = None
    http_port: int | None = None
    audit: str | bool = True
    tier: str | None = None
    init_replication_factor: int | None = None
    config_path: str | None = None
    name: str | None = None
    version: str | None = None
    cluster_uuid: str | None = None
    replicaset_name: str | None = None
    _replicaset_uuid: str | None = None
    failure_domain: dict[str, str] = field(default_factory=dict)
    _service_password: str | None = None
    service_password_file: str | None = None
    env: dict[str, str] = field(default_factory=dict)
    process: subprocess.Popen | None = None
    raft_id: int = INVALID_RAFT_ID
    # The process and the incarnation when wait_online() last saw the instance
    # Online. None if it did not see it Online yet.
    _last_online_pid: int | None = None
    _last_online_incarnation: int = 0
    _on_output_callbacks: list[Callable[[bytes], None]] = field(default_factory=list)

    iproto_tls: tuple[Path, Path, Path] | None = None
    """
    order: (CERT_FILE, KEY_FILE, CA_FILE)
    """
    iproto_tls_enabled: bool | None = None
    iproto_tls_cert: str | None = None
    iproto_tls_key: str | None = None
    iproto_tls_ca: str | None = None

    symlink_created = False
    cluster: "Cluster | None" = None

    # Used as a timeout for network operations
    pytest_timeout: int | float | None = None

    @property
    def default_rpc_timeout(self) -> int | float:
        return self.pytest_timeout if self.pytest_timeout is not None else DEFAULT_RPC_TIMEOUT

    @property
    def instance_dir(self):
        assert self._instance_dir
        return self._instance_dir

    @property
    def backup_dir(self):
        return self._backup_dir if self._backup_dir is not None else os.path.join(self.instance_dir, "backup")

    @property
    def iproto_listen(self):
        if self.host is None or self.port is None:
            return None
        return f"{self.host}:{self.port}"

    @property
    def pg_listen(self):
        if self.pg_host is None or self.pg_port is None:
            return None
        return f"{self.pg_host}:{self.pg_port}"

    @property
    def http_listen(self):
        if self.http_host is None or self.http_port is None:
            return None
        return f"{self.http_host}:{self.http_port}"

    def current_state(self, target: "Instance | None" = None) -> tuple[str, int]:
        return self.states(target)[0]

    def states(
        self,
        instance: "Instance | None" = None,
        error_log_level: int = logging.ERROR,
        timeout: int | float | None = None,
    ) -> tuple[tuple[str, int], tuple[str, int]]:
        """Returns a pairs (current_state, target_state). State is pair (variant, incarnation)"""
        info = self.instance_info(instance, timeout=timeout, error_log_level=error_log_level)
        current = info["current_state"]
        target = info["target_state"]
        return (current["variant"], current["incarnation"]), (target["variant"], target["incarnation"])

    def get_tier(self):
        return "default" if self.tier is None else self.tier

    def uuid(self):
        return self.eval("return box.info.uuid")

    def replicaset_uuid(self):
        assert self._replicaset_uuid
        return self._replicaset_uuid

    def picodata_version(self):
        return self.call(".proc_version_info")["picodata_version"]

    def assert_error_injection_supported(self, error: str):
        """
        Fail explicitly if this instance's binary doesn't support error injection.
        """
        assert_error_injection_supported(self.executable.command, error)

    @property
    def audit_flag_value(self):
        """
        This property abstracts away peculiarities of the audit config.
        This is the value we're going to pass via `--audit`, or `None`
        if audit is disabled for this instance.
        """
        if self.audit:
            if isinstance(self.audit, bool):
                return "/dev/stderr"
            if isinstance(self.audit, str):
                return self.audit
        return None

    @property
    def command(self):
        audit = self.audit_flag_value

        # fmt: off
        return [
            self.executable.command, "run",
            *([f"--cluster-name={self.cluster_name}"] if self.cluster_name else []),
            *([f"--instance-name={self.name}"] if self.name else []),
            *([f"--replicaset-name={self.replicaset_name}"] if self.replicaset_name else []),
            *([f"--instance-dir={self._instance_dir}"] if self._instance_dir else []),
            *([f"--backup-dir={self._backup_dir}"] if self._backup_dir else []),
            *([f"--share-dir={self.share_dir}"] if self.share_dir else []),
            *([f"--iproto-listen={self.iproto_listen}"] if self.iproto_listen else []),
            *([f"--pg-listen={self.pg_listen}"] if self.pg_listen else []),
            *([f"--http-listen={self.http_listen}"] if self.http_listen else []),
            *([f"-c instance.pgproto.tls.enabled={self.pg_ssl}"] if self.pg_ssl else []),
            *([f"-c instance.pgproto.tls.cert_file={self.pg_ssl_cert_file}"] if self.pg_ssl and self.pg_ssl_cert_file else []),
            *([f"-c instance.pgproto.tls.key_file={self.pg_ssl_key_file}"] if self.pg_ssl and self.pg_ssl_key_file else []),
            *([f"-c instance.pgproto.tls.ca_file={self.pg_ssl_ca_file}"] if self.pg_ssl and self.pg_ssl_ca_file else []),
            *([f"--peer={str.join(',', self.peers)}"] if self.peers else []),
            *(f"--failure-domain={k}={v}" for k, v in self.failure_domain.items()),
            *(["--init-replication-factor", f"{self.init_replication_factor}"]
              if self.init_replication_factor is not None else []),
            *(["--config", self.config_path] if self.config_path is not None else []),
            *(["--tier", self.tier] if self.tier is not None else []),
            *(["--audit", audit] if audit else []),
            *(["-c instance.iproto.tls.enabled=true"] if self.iproto_tls_enabled else []),
            *([f"-c instance.iproto.tls.cert_file={self.iproto_tls_cert}"] if self.iproto_tls_cert else []),
            *([f"-c instance.iproto.tls.key_file={self.iproto_tls_key}"] if self.iproto_tls_key else []),
            *([f"-c instance.iproto.tls.ca_file={self.iproto_tls_ca}"] if self.iproto_tls_ca else []),
        ]
        # fmt: on

    def __repr__(self):
        maybe_process = f", process.pid={self.process.pid}" if self.process else ""
        maybe_version = f", version={self.version}" if self.version else ""
        maybe_log_file = f", log_file={self.log_file()}" if self.log_file() else ""
        executable_path = f"executable.path={self.executable.path}"
        executable_version = f"executable.version={self.executable.version}"
        return f"Instance({self.name}, iproto_listen={self.iproto_listen}, cluster={self.cluster_name}, {executable_path}, {executable_version}{maybe_version}{maybe_process}{maybe_log_file})"  # noqa: E501

    def __hash__(self):
        return hash((self.cluster_name, self.name))

    def connect_via_pgproto(self, *, timeout: int | None = None, user: str, password: str):
        # TODO: if chap-sha1 is ever supported, we can default to _pico_service here.

        try:
            return psycopg.connect(
                user=user, password=password, host=self.pg_host, port=self.pg_port, connect_timeout=timeout
            )
        except Exception as e:
            if can_cause_fail(e):
                self.check_process_alive()
            # if process is dead, the above call will raise an exception
            # otherwise we raise the original exception
            raise e from e

    @contextmanager
    def connect(self, *, timeout: int | float, user: str | None = None, password: str | None = None):
        # Scale every iproto RPC timeout (both the DEFAULT_RPC_TIMEOUT and the
        # ones passed explicitly by tests) for slow environments, e.g. ASan
        # builds. In a normal run TIMEOUT_SCALE == 1 and this is a no-op.
        timeout *= TIMEOUT_SCALE
        if user is None:
            user = "pico_service"
            if password is None:
                password = self.service_password

        need_iproto_tls = self.iproto_tls is not None and len(self.iproto_tls) == 3

        try:
            c = Connection(
                self.host,
                self.port,
                user=user,
                password=password,
                socket_timeout=timeout,
                connection_timeout=timeout,
                connect_now=True,
                fetch_schema=False,
                reconnect_max_attempts=0,
                transport="ssl" if need_iproto_tls else None,
                ssl_cert_file=str(self.iproto_tls[0]) if need_iproto_tls else None,  # type: ignore
                ssl_key_file=str(self.iproto_tls[1]) if need_iproto_tls else None,  # type: ignore
                ssl_ca_file=str(self.iproto_tls[2]) if need_iproto_tls else None,  # type: ignore
            )
        except Exception as e:
            if can_cause_fail(e):
                self.check_process_alive()
            # if process is dead, the above call will raise an exception
            # otherwise we raise the original exception
            raise e from e

        try:
            yield c
        finally:
            c.close()

    def call(
        self,
        fn,
        *args,
        user: str | None = None,
        password: str | None = None,
        timeout: int | float | None = None,
        error_log_level: int = logging.ERROR,
    ):
        if fn == "pico._inject_error":
            # This stored procedure only exists in binaries built with the
            # `error_injection` feature. Report this explicitly instead of
            # failing with "Procedure 'pico._inject_error' is not defined".
            self.assert_error_injection_supported(str(args[0]))

        if timeout is None:
            timeout = self.default_rpc_timeout
        log.info(f"{self.name or self.port} RPC CALL {fn}{clamp_for_logs(args)}", stacklevel=2)
        try:
            with self.connect(timeout=timeout, user=user, password=password) as conn:
                result = conn.call(fn, args)
                log.info(f"{self.name or self.port} RPC CALL {fn} result: {clamp_for_logs(result)}", stacklevel=2)
                return result
        except Exception as e:
            log.log(error_log_level, f"{self.name or self.port} RPC CALL {fn} failed: {e}", stacklevel=2)
            if can_cause_fail(e):
                self.check_process_alive()
            raise e from e

    def eval(
        self,
        expr,
        *args,
        user: str | None = None,
        password: str | None = None,
        timeout: int | float | None = None,
        error_log_level: int = logging.ERROR,
    ):
        if timeout is None:
            timeout = self.default_rpc_timeout
        # NOTE: Not using short_expr at first intentionally
        log.info(f"{self.name or self.port} RPC EVAL `{expr}` {clamp_for_logs(args)}", stacklevel=2)
        short_expr = shorten_expr_for_log(expr)
        try:
            with self.connect(timeout=timeout, user=user, password=password) as conn:
                result = conn.eval(expr, *args)
                log.info(
                    f"{self.name or self.port} RPC EVAL `{short_expr}` result: {clamp_for_logs(result)}",
                    stacklevel=2,
                )
                return result
        except Exception as e:
            log.log(error_log_level, f"{self.name or self.port} RPC EVAL `{short_expr}` failed: {e}", stacklevel=2)
            if can_cause_fail(e):
                self.check_process_alive()
            raise e from e

    def kill(self):
        """Kill the instance brutally with SIGKILL"""
        if self.process is None:
            # Be idempotent
            return

        log.info(f"Instance.kill({self})")

        pid = self.process.pid
        with suppress(ProcessLookupError, PermissionError):
            os.killpg(pid, signal.SIGKILL)
            with suppress(ChildProcessError):
                os.waitpid(pid, 0)
            log.info(f"{self} killed")
        self.process = None

    def hash(self, tup: tuple, key_def: KeyDef) -> int:
        tup_str = "{{ {} }}".format(", ".join(str(x) for x in tup))
        lua = """
            return require("key_def").new({kd}):hash(box.tuple.new({t}))
        """.format(t=tup_str, kd=str(key_def))
        return self.eval(lua)

    def bucket_id(self, tup: tuple, key_def: KeyDef, *, bucket_count: int = 3000) -> int:
        """Return the one-based bucket ID for the tuple's sharding key."""
        return self.hash(tup, key_def) % bucket_count + 1

    def replicaset_master_name(self) -> str:
        """
        Returns `current_master_name` of this instance's replicaset.
        Waits until `current_master_name` == `target_master_name` if there's a
        master switchover in process.
        """

        def make_attempt():
            current_master_name = self.eval(
                """
                local replicaset_name = pico.instance_info(...).replicaset_name
                local info = box.space._pico_replicaset:get(replicaset_name)
                if info.target_master_name ~= info.current_master_name then
                    error(string.format('master is transitioning from %s to %s', info.current_master_name, info.target_master_name))
                end
                return info.current_master_name
                """,  # noqa: E501
                self.name,
            )
            assert current_master_name
            return current_master_name

        return Retriable().call(make_attempt)  # type: ignore

    def sql(
        self,
        sql: str,
        *params,
        options: Optional[Dict[str, Any]] = None,
        strip_metadata=True,
        sudo=False,
        user: str | None = None,
        password: str | None = None,
        timeout: Optional[int | float] = None,
        error_log_level: int = logging.ERROR,
    ):
        """
        Run SQL query and return result.
        Parameters:
        * `sudo`: Whether the query is executed with 'admin' privileges or not.
        * `strip_metadata`: If `true`, the "metadata" field of the response is
            removed and only the list of rows is returned (the "rows" field).
            If the response instead contains just the "row_count" field, this
            parameter is ignored.
        """

        if timeout is None:
            timeout = self.default_rpc_timeout

        # NOTE: Not using short_expr at first intentionally
        log.info(f"{self.name or self.port} RPC SQL `{sql}` {clamp_for_logs(params)} {options}", stacklevel=2)
        short_sql = shorten_expr_for_log(sql)
        try:
            with self.connect(timeout=timeout, user=user, password=password) as conn:
                result = conn.sql(sql, sudo=sudo, *params, options=options)
                log.info(
                    f"{self.name or self.port} RPC SQL `{short_sql}` result: {clamp_for_logs(result)}",
                    stacklevel=2,
                )
            if strip_metadata and "rows" in result:
                return result["rows"]
            return result
        except Exception as e:
            log.log(error_log_level, f"{self.name or self.port} RPC SQL to `{short_sql}` failed: {e}", stacklevel=2)
            if can_cause_fail(e):
                self.check_process_alive()
            raise e from e

    def insert_rows(self, table: str, cols: list[str], rows):
        """Insert `rows` into `cols` of `table` in one statement, the values
        written as literals by `sql_literal`."""
        values = ", ".join("(" + ", ".join(sql_literal(v) for v in row) + ")" for row in rows)
        self.sql(f"INSERT INTO {table} ({', '.join(cols)}) VALUES {values}")

    def retriable_sql(
        self,
        sql: str,
        *params,
        sudo: bool = False,
        user: str | None = None,
        password: str | None = None,
        fatal: Type[Exception] | Tuple[Type[Exception], ...] = ProcessDead,
        fatal_predicate: Callable[[Exception], bool] | str = lambda x: False,
    ) -> dict:
        """Retry SQL query with constant rate until success or fatal is raised"""

        predicate: Any = fatal_predicate
        if type(fatal_predicate) is str:

            def fatal_message(e: Exception) -> bool:
                return bool(re.search(fatal_predicate, str(e)))

            predicate = fatal_message

        attempt = 0

        def do_sql():
            nonlocal attempt
            attempt += 1
            if attempt > 1:
                log.warning(f"retrying SQL query `{sql}` ({attempt=})")

            return self.sql(sql, *params, sudo=sudo, user=user, password=password)

        return Retriable(
            fatal=fatal,
            fatal_predicate=predicate,
        ).call(do_sql)

    def create_user(
        self,
        with_name: str,
        with_password: str,
        with_auth: str | None = None,
        user: str | None = None,
        password: str | None = None,
        timeout: int | float | None = None,
    ):
        sql = f"CREATE USER \"{with_name}\" WITH PASSWORD '{with_password}' " + (
            ("USING " + with_auth) if with_auth else ""
        )
        self.sql(
            sql=sql,
            user=user,
            password=password,
            timeout=timeout,
        )

    def start_termination(self, on_shutdown_timeout: int | None = None):
        """Terminate the instance gracefully with SIGTERM"""
        if self.process is None:
            # Be idempotent
            return None

        log.info(
            f"Instance.start_termination({self}, on_shutdown_timeout={on_shutdown_timeout}) termintating instance ..."
        )

        # Wake the process up in case it was suspended via SIGSTOP (happens in some tests)
        with suppress(ProcessLookupError, PermissionError):
            os.killpg(self.process.pid, signal.SIGCONT)

        if on_shutdown_timeout:
            try:
                self.eval("box.ctl.set_on_shutdown_timeout(...)", on_shutdown_timeout, timeout=on_shutdown_timeout)
            except Exception:
                # It's possible that the process was terminated before we called
                # this function, e.g. if the instance was expelled with --force.
                # In such cases `self.process` is not set to `None`, so the guard
                # above doesn't help us. Thankfully the code bellow doesn't break
                # if the process is already dead, so let's just pass through.
                pass

        # Send SIGTERM to trigger graceful shutdown
        self.process.terminate()

    def await_termination(self, kill_after_seconds=PROCESS_EXIT_TIMEOUT) -> int | None:
        if self.process is None:
            # Idempotency
            return None

        log.info(f"Instance.await_termination({self}, kill_after_seconds={kill_after_seconds})")

        try:
            rc = self.process.wait(timeout=kill_after_seconds)
            log.info(f"{self} terminated: rc = {rc}")
            self.process = None
            return rc
        except subprocess.TimeoutExpired:
            # self.kill() is called in finally anyway after this
            log.info(f"{self} graceful shutdown timed out with timeout {kill_after_seconds}")
            raise GracefulShutdownTimedOut(self, kill_after_seconds)
        finally:
            # SIGKILL the process as a fallback to avoid leaving stray picodata
            # processes hanging around in the background
            self.kill()
            self.process = None

    def terminate(self, kill_after_seconds=PROCESS_EXIT_TIMEOUT, on_shutdown_timeout: int | None = None) -> int | None:
        self.start_termination(on_shutdown_timeout=on_shutdown_timeout)
        return self.await_termination(kill_after_seconds=kill_after_seconds)

    def name_or_port(self):
        return self.name or f":{self.port}"

    def _process_output(self, src, out: io.TextIOWrapper):
        is_a_tty = sys.stdout.isatty()

        def make_prefix():
            id = self.name_or_port()
            prefix = f"{id:<11} | "

            if is_a_tty:
                prefix = self.color_code + prefix + ColorCode.Reset

            return prefix.encode("utf-8")

        prefix = make_prefix()
        name_was = self.name
        # `iter(callable, sentinel)` form: calls callable until it returns sentinel
        for line in iter(src.readline, b""):
            # Update the log prefix if the name changed. This is needed because
            # when an instance starts up without an explicit --instance-name we
            # only find out it's name after it has initialized.
            # Do this here, because this is where the thread wakes up after
            # blocking on the input stream.
            if name_was != self.name:
                name_was = self.name
                prefix = make_prefix()

            with OUT_LOCK:
                out.buffer.write(prefix)
                out.buffer.write(line)
                out.flush()
                for cb in self._on_output_callbacks:
                    cb(line)

        # Close the stream, because `Instance.fail_to_start` is waiting for it
        src.close()

    def on_output_line(self, cb: Callable[[bytes], None]):
        self._on_output_callbacks.append(cb)

    def start(
        self,
        peers: Optional[List["Instance"]] = None,
        cwd=None,
    ):
        if self.process:
            # Be idempotent
            return

        log.info(f"Instance.start({self}) starting...")

        if peers is not None:
            self.peers = list(map(lambda i: i.iproto_listen, peers))

        env = {**self.env}

        for key in env:
            error = key.removeprefix(ERROR_INJECTION_ENV_PREFIX)
            if error != key:
                # Picodata silently ignores these variables when built without
                # the `error_injection` feature, so check it up front.
                self.assert_error_injection_supported(error)

        # Set a default, but let os.environ override it
        if "PICODATA_LOG_LEVEL" not in env:
            env["PICODATA_LOG_LEVEL"] = "verbose"

        # Enable dumping panic backtraces to a file, so that we can report
        # panic in `Instance.check_process_alive`
        env["PICODATA_INTERNAL_BACKTRACE_DUMP"] = "1"

        # Tarantool starts one memtx sort thread per host CPU, and each
        # thread leaves a 4 MiB slab that goes to core dumps. Picodata
        # drops TT_MEMTX_SORT_THREADS, so use the legacy variable.
        env.setdefault("OMP_NUM_THREADS", "1")

        passthrough_env = [
            "ASAN_OPTIONS",
            "ASAN_SYMBOLIZER_PATH",
            "LLVM_PROFILE_FILE",
            "LSAN_OPTIONS",
            "PATH",
            "PICODATA_LOG_LEVEL",
            "RUST_BACKTRACE",
            "TERM",
        ]
        for key in passthrough_env:
            val = os.environ.get(key)
            if val is not None:
                env[key] = val

        if os.getenv("NOLOG"):
            out = subprocess.DEVNULL
        else:
            out = subprocess.PIPE

        self.process = subprocess.Popen(
            self.command,
            cwd=cwd or self.cwd,
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=out,
            stderr=out,
            # Picodata instance consists of two processes: a supervisor
            # and a child. Pytest manages it at the level of linux
            # process groups that is a collection of related processes
            # which can all be signalled at once.
            #
            # According to `man 2 kill`:
            # > If `pid` is less than -1, then `sig` is sent to every
            # > process in the process group whose ID is `-pid`.
            #
            # For `os.killpg()` to work properly (killing this
            # particular instance and not others) we want each instance
            # to form its own process group. The easiest way to
            # accomplish it is to start a new session. With this flag
            # pytest implicitly calls `setsid()`.
            start_new_session=True,
        )

        # Assert a new process group is created
        assert os.getpgid(self.process.pid) == self.process.pid

        if out == subprocess.DEVNULL:
            return

        for src, out in [  # type: ignore
            (self.process.stdout, sys.stdout),
            (self.process.stderr, sys.stderr),
        ]:
            threading.Thread(
                target=self._process_output,
                args=(src, out),
                daemon=True,
            ).start()

    def fail_to_start(self, timeout: int = PROCESS_EXIT_TIMEOUT, expected_log: str | None = None):
        assert self.process is None, "process is already running"

        if expected_log is not None:
            lc = log_crawler(self, expected_log)
        else:
            lc = None

        self.start()
        assert self.process

        try:
            rc = self.process.wait(timeout)

            # Wait for all the output to be handled in the separate threads
            while not self.process.stdout.closed or not self.process.stderr.closed:  # type: ignore
                time.sleep(0.1)

            self.process = None
            assert rc != 0
        except Exception as e:
            self.kill()

            raise e from e

        if lc is not None:
            # The process is already dead and stdout/stderr threads have finished processing everything,
            # so using lc.matched here is not flaky.
            assert lc.matched

    def wait_process_stopped(self, timeout: int = PROCESS_EXIT_TIMEOUT):
        if self.process is None:
            return

        # FIXME: copy-pasted from above
        self.process.wait(timeout)

        # When logs are disabled stdour and stderr are set to None
        if not (self.process.stdout or self.process.stderr):
            self.process = None
            return

        # Wait for all the output to be handled in the separate threads
        while not self.process.stdout.closed or not self.process.stderr.closed:  # type: ignore
            time.sleep(0.1)

        self.process = None

    def restart(self, kill: bool = False, remove_data: bool = False):
        if kill:
            self.kill()
        else:
            self.terminate()

        if remove_data:
            self.remove_data()
            self.remove_backup()

        self.start()

    def remove_data(self):
        log.info(f"removing instance_dir of {self}")
        shutil.rmtree(self.instance_dir)
        # A new instance starts again from incarnation 1.
        self._last_online_pid = None
        self._last_online_incarnation = 0

    def get_metrics(self) -> dict[str, Metric]:
        response = requests.get(f"http://{self.http_listen}/metrics")
        response.raise_for_status()

        metrics = dict()
        for metric in text_string_to_metric_families(response.text):
            metrics[metric.name] = metric

        return metrics

    def remove_backup(self):
        path = Path(self.backup_dir)
        log.info(f"removing backup_dir of {self}")
        if path.exists():
            shutil.rmtree(path)

    def raft_propose_nop(self):
        return self.call("pico.raft_propose_nop")

    def raft_compact_log(self, up_to: int = 2**64 - 1) -> int:
        """
        Trim raft log up to the given index (excluding the index
        itself). By default all entries are compacted so the log
        remains empty.

        Return the new first_index after compaction.
        """
        return self.call("pico.raft_compact_log", up_to)

    def raft_first_index(self) -> int:
        """
        Return the raft first_index value that is `(compacted_index or 0) + 1`.
        """

        return self.call("pico.raft_compact_log", 0)

    def space_id(self, space: str | int) -> int:
        """
        Get space id by space name.
        If id is supplied instead it is just returned back.

        This method is useful in functions which can take both id and space name.
        """
        match space:
            case int():
                return space
            case str():
                return self.eval("return box.space[...].id", space)
            case _:
                raise TypeError("space must be str or int")

    def cas(
        self,
        op_kind: Literal["insert", "replace", "delete", "update"],
        table: str | int,
        tuple: Tuple | List | None = None,
        *,
        key: Tuple | List | None = None,
        ops: Tuple | List | None = None,
        index: int | None = None,
        term: int | None = None,
        ranges: List[CasRange] | None = None,
        user: int | None = None,
    ) -> tuple[int, int]:
        """
        Performs a clusterwide compare and swap operation.

        E.g. it checks the `predicate` on leader and if no conflicting entries were found
        appends the `op` to the raft log and returns its index.

        ASSUMPTIONS
        It is assumed that this operation is called on leader.
        Failing to do so will result in an error.
        """
        if index is None:
            index = self.raft_read_index()
            term = self.raft_term_by_index(index)
        elif term is None:
            term = self.raft_term_by_index(index)

        table_id = self.space_id(table)

        predicate_ranges = []
        if ranges is not None:
            for range in ranges:
                assert range.key_min == range.key_max, "we don't use other ranges ever"
                range_key = range.key_min["key"]
                key_packed = msgpack.packb(range_key)
                bounds = dict(kind="eq", key=key_packed)
                range_packed = dict(table=table_id, bounds=bounds)
                predicate_ranges.append(range_packed)

        predicate = dict(
            index=index,
            term=term,
            ranges=predicate_ranges,
        )

        dml = dict(
            kind="dml",
            op_kind=op_kind,
            table=table_id,
        )
        if op_kind in ["insert", "replace"]:
            assert tuple
            dml["tuple"] = msgpack.packb(tuple)
        elif op_kind == "delete":
            assert key
            dml["key"] = msgpack.packb(key)
        elif op_kind == "update":
            assert key
            dml["key"] = msgpack.packb(key)
            assert ops
            dml["ops"] = [msgpack.packb(op) for op in ops]  # type: ignore
        else:
            raise Exception(f"unsupported {op_kind=}")

        # guest has super privs for now by default this should be equal
        # to ADMIN_USER_ID on the rust side
        as_user = user if user is not None else 1
        dml["initiator"] = as_user
        res = self.call(".proc_cas_v2", self.cluster_name, predicate, dml, as_user)

        return (res["index"], res["res_row_count"])

    def pico_property(self, key: str):
        tup = self.call("box.space._pico_property:get", key)
        if tup is None:
            return None

        return tup[1]

    def next_schema_version(self) -> int:
        return self.pico_property("next_schema_version") or 1

    def create_table(self, params: dict, timeout: float = 10) -> int:
        """
        DEPRECATED: use Instance.sql(...) instead of this function.

        Creates a table. Returns a raft index at which a newly created table
        has to exist on all peers.

        Submits SQL: CREATE TABLE.
        """
        name = params["name"]
        format = params["format"]
        engine = params.get("engine", "")
        distribution = params["distribution"]

        primary_key = ",".join(params["primary_key"])
        sharding_key = ",".join(params.get("sharding_key", ""))

        data = ""

        for record in format:
            is_nullable = "NOT NULL" if not record["is_nullable"] else ""
            data += f'"{record["name"]}" {record["type"].upper()} {is_nullable},'

        if params["distribution"] == "global":
            distribution = "GLOBALLY"
        elif params["distribution"] == "sharded":
            distribution = f"BY ({sharding_key})"
        else:
            raise Exception(f"Wrong distribution: {params['distribution']}.Possible options: global, sharded")

        if engine:
            engine = f"USING {engine}"

        self.sql(
            f'CREATE TABLE "{name}" ('
            f"{data} "
            f"PRIMARY KEY ({primary_key})) "
            f"{engine} "
            f"DISTRIBUTED {distribution} "
            f"OPTION (TIMEOUT = {timeout});",
            timeout=timeout + 0.5,
        )

        return self.raft_get_index()

    def drop_table(self, table: int | str, timeout: float = 10) -> int:
        """
        DEPRECATED: use Instance.sql(...) instead of this function

        Drops the table. Returns a raft index at which the table has to be
        dropped on all peers.
        """
        self.sql(
            f'DROP TABLE "{table}" OPTION (TIMEOUT = {timeout});',
            timeout=timeout + 0.5,
        )
        return self.raft_get_index()

    def abort_ddl(self, timeout: float = 10) -> int:
        """
        Aborts a pending DDL operation and waits for abort to be committed localy.
        If `timeout` is reached earlier returns an error.

        Returns an index of the corresponding DdlAbort raft entry, or an error if
        there is no pending DDL operation.
        """
        index = self.call("pico.abort_ddl", timeout, timeout=timeout + 0.5)
        return index

    def propose_create_space(self, space_def: Dict[str, Any], wait_index: bool = True, timeout: int = 10) -> int:
        """
        Proposes a space creation ddl prepare operation. Returns the index of
        the corresponding finalizing ddl commit or ddl abort entry.

        If `wait_index` is `True` will wait for the finalizing entry
        to be applied for `timeout` seconds.
        """
        op = dict(
            kind="ddl_prepare",
            schema_version=self.next_schema_version(),
            ddl=dict(kind="create_table", **space_def),
        )
        # TODO: rewrite the test using pico.cas
        index = self.call("pico.raft_propose", op, timeout=timeout)
        # Index of the corresponding ddl abort / ddl commit entry
        index_fin = index + 1
        if wait_index:
            self.raft_wait_index(index_fin)

        return index_fin

    def assert_raft_status(self, state, leader_id=None):
        status = self.call(".proc_raft_info")

        if leader_id is None:
            leader_id = status["leader_id"]

        assert {
            "raft_state": status["state"],
            "leader_id": status["leader_id"],
        } == {"raft_state": state, "leader_id": leader_id}

    def check_process_alive(self):
        if self.process is None:
            raise ProcessDead("process was not started")

        try:
            # Note: The process may have crashed due to the RPC, but there may
            # be a race between when the python connector receives the
            # connection reset error and when the OS will finish cleaning up
            # the process. So we introduce a tiny timeout here (which may still not
            # be enough in every case).
            # Using 0.05s instead of 1s to avoid slowing down startup polling.
            exit_code = self.process.wait(timeout=0.08)  # type: ignore
        except subprocess.TimeoutExpired:
            # it's fine, the process is still running
            pass
        else:
            message = f"process exited unexpectedly, {exit_code=} (instance {self.name_or_port()})"

            # `tools/sanitizer.py` sets `exitcode` in `ASAN_OPTIONS`. Parse it so we can mark exits with this exit
            # code as ASAN failures.
            asan_exitcode = get_configured_asan_exit_code()
            if asan_exitcode is not None and exit_code == asan_exitcode:
                message += ". This is likely an ASAN failure, see process stderr"

            pid = self.process.pid
            bt = os.path.join(self.cwd, f"picodata-{pid}.backtrace")
            if os.path.exists(bt):
                with open(bt, "r") as f:
                    backtrace = f.read()
                message += "\n\n"
                message += backtrace

            if self.log_file():
                message += f"\ninstance logs have been written to '{self.log_file()}'"

            raise ProcessDead(message)

    def assert_process_dead(self):
        try:
            self.check_process_alive()
            assert False
        except ProcessDead:
            # Make it so we can call Instance.start later
            self.process = None

    def instance_info(
        self,
        target: "Instance | None" = None,
        timeout: int | float | None = None,
        error_log_level: int = logging.ERROR,
    ) -> dict[str, Any]:
        """Call .proc_instance_info on the instance
        and update the related properties on the object.
        """
        if not target:
            # Normalize the arguments
            target = self

        # Ask about the instance by name only when it's a different one. Names
        # are reused: `choose_instance_name` gives the name of an expelled
        # instance to the next one joining, and _pico_instance is keyed by
        # name, so while an instance replays the raft log a lookup by its name
        # may describe its predecessor. Passing None makes the instance report
        # the record it tracks by raft_id, which is never reused.
        requested_name = None if target is self else target.name
        info = self.call(".proc_instance_info", requested_name, timeout=timeout, error_log_level=error_log_level)
        assert isinstance(info, dict)

        assert isinstance(info["raft_id"], int)
        target.raft_id = info["raft_id"]

        assert isinstance(info["name"], str)
        target.name = info["name"]

        assert isinstance(info["replicaset_name"], str)
        target.replicaset_name = info["replicaset_name"]

        assert isinstance(info["replicaset_uuid"], str)
        target._replicaset_uuid = info["replicaset_uuid"]

        assert isinstance(info["tier"], str)
        target.tier = info["tier"]

        assert isinstance(info["cluster_name"], str)
        target.cluster_name = info["cluster_name"]

        assert isinstance(info["cluster_uuid"], str)
        target.cluster_uuid = info["cluster_uuid"]

        assert isinstance(info["picodata_version"], str)
        target.version = info["picodata_version"]

        if not target.symlink_created and target._instance_dir:
            instance_dir_by_name = Path(target._instance_dir).parent / target.name  # type: ignore
            if not instance_dir_by_name.exists():
                os.symlink(target._instance_dir, instance_dir_by_name, target_is_directory=True)
                log.info(f"created a symlink {target._instance_dir} -> {instance_dir_by_name}")
                target.symlink_created = True

        return info

    def wait_online(
        self,
        timeout: int | float = WAIT_ONLINE_TIMEOUT,
        expected_incarnation: int | None = None,
    ):
        """Wait until instance attains Online grade.

        This function will periodically check the current instance's grade and
        reset the timeout each time the grade changes.

        Args:
            timeout (int | float, default=6): time limit since last grade change

        Raises:
            AssertionError: if doesn't succeed within timeout
            ReplicationBroken: if instance is still Offline due to replication
                conflicts when the timeout expires (e.g., issue #2701 - master
                switchover during DDL)
        """

        log.info(f"Instance.wait_online({self})")

        if self.process is None:
            raise ProcessDead("process was not started")
        pid = self.process.pid

        start = time.monotonic()
        deadline = start + timeout
        next_retry = start
        retry_interval = 0.05
        max_retry_interval = 2.0
        last_state = None
        replication_broken = None
        while True:
            now = time.monotonic()
            if replication_broken is not None and now >= deadline:
                raise replication_broken
            assert now < deadline, "timeout"

            # Throttling with exponential backoff
            if now < next_retry:
                time.sleep(next_retry - now)
            next_retry = time.monotonic() + retry_interval
            retry_interval = min(retry_interval * 1.5, max_retry_interval)

            state, target_state = (None, None)
            try:
                # Fetch state
                # Cap one attempt at DEFAULT_RPC_TIMEOUT. The loop's deadline
                # stays the overall budget. An instance can accept a connection
                # and then never answer it -- parked in box.cfg, held by an
                # error injection, or SIGSTOPped by the test itself -- and no
                # FIN arrives to cut the wait short. Unbounded, one such attempt
                # spends default_rpc_timeout, which is the entire per-test
                # budget, and the test dies instead of retrying.
                (state, incarnation), (target_state, _) = self.states(
                    error_log_level=logging.WARNING, timeout=DEFAULT_RPC_TIMEOUT
                )
                if (state, incarnation) != last_state:
                    last_state = (state, incarnation)
                    deadline = time.monotonic() + timeout

                # Check if instance is intentionally Offline due to replication issues
                # This can happen during master switchover with DDL conflicts (issue #2701)
                if state == "Offline" and target_state == "Offline":
                    target_state_reason = self._get_target_state_reason(timeout=DEFAULT_RPC_TIMEOUT)
                    if target_state_reason and "Replication broken" in target_state_reason:
                        raise ReplicationBroken(f"Instance '{self.name}' has replication broken: {target_state_reason}")
                # Not Offline because of replication anymore: a timeout from now
                # on must not report a ReplicationBroken seen earlier.
                replication_broken = None

                # Check state
                assert state == "Online"
                if expected_incarnation is not None:
                    assert incarnation == expected_incarnation
                elif self._last_online_pid not in (None, pid):
                    # Restarted after a kill, a crash or a shutdown without a
                    # quorum: until the instance catches up, its own raft
                    # storage still says Online with the old incarnation. Each
                    # restart requests Online again and gets a new incarnation.
                    assert incarnation > self._last_online_incarnation
                self._last_online_pid = pid
                self._last_online_incarnation = incarnation

                # Success!
                elapsed = time.monotonic() - start
                log.info(f"Instance.wait_online({self}) succeeded in {elapsed:.3f}s")
                break

            except ProcessDead as e:
                raise e from e
            except ReplicationBroken as e:
                # The reason can be left from an earlier incarnation: after a
                # restart, the instance listens before it requests Online. So
                # try again until the deadline. Then raise this exact type,
                # because callers catch it (e.g. to xfail on issue #2701).
                replication_broken = e
            except Exception as e:
                match e.args:
                    case (ErrorCode.Loading, _) if time.monotonic() > start + timeout * 6:
                        # This error is returned when instance is in the middle
                        # of bootstrap (box.cfg{} is running). This sometimes
                        # takes quite a long time in our test runs, so we put
                        # this crutch in for that special case. The logic is:
                        # if tarantool is taking too long to bootstrap it's
                        # probably not our fault.
                        if state is not None and target_state is not None:
                            raise Exception(self._wait_online_failure_message(state, target_state)) from e
                        else:
                            raise e from e
                    case _ if time.monotonic() > deadline:
                        if state is not None and target_state is not None:
                            raise Exception(self._wait_online_failure_message(state, target_state)) from e
                        else:
                            raise e from e

        log.info(f"{self} is online")

    def _get_target_state_reason(self, timeout: int | float | None = None) -> str | None:
        """Fetch target_state_reason for this instance from _pico_instance.

        Uses direct space query instead of SQL to avoid incrementing
        pico_sql_query metrics (which would break metrics tests).

        Returns None if the reason cannot be fetched (no cluster, no leader, etc).
        """
        if not self.cluster:
            return None

        leader = self.cluster.leader(timeout=timeout)
        return leader.eval(
            """
            local name = ...
            local tuple = box.space._pico_instance.index._pico_instance_name:get(name)
            if tuple then
                return tuple.target_state_reason
            end
            return nil
            """,
            self.name,
            timeout=timeout,
        )

    def _wait_online_failure_message(self, current_state: str, target_state: str) -> str:
        last_error = None
        governor_status = None
        leader = None

        # We don't use default_rpc_timeout here because nothing depends on
        # these RPCs except the text of the exception below. wait_online() has
        # already spent its deadline by the time we get here, so running them
        # for the whole per-test budget on top of that lets pytest-timeout
        # kill the test while this message is still being built.
        try:
            if self.cluster:
                leader = self.cluster.leader(timeout=DEFAULT_RPC_TIMEOUT)
                leader_runtime_info = leader.call(".proc_runtime_info_v2", timeout=DEFAULT_RPC_TIMEOUT)
                last_error = leader_runtime_info["internal"].get("governor_loop_last_error")
                governor_status = leader_runtime_info["internal"].get("governor_loop_status")
                del leader_runtime_info

        except ProcessDead as e:
            raise e from e
        except Exception as e:
            log.warning(f"Failed getting governor info: {e}")

        state_repr = current_state if current_state == target_state else f"{current_state} -> {target_state}"
        try:
            target_state_reason = self._get_target_state_reason(timeout=DEFAULT_RPC_TIMEOUT)
        except Exception as e:
            target_state_reason = f"ERROR: failed getting target_state_reason: {e}"

        message = f"""
Timed out waiting for instance '{self.name_or_port()}' state 'Online'.
Expected state 'Online', actual: '{state_repr}'
"""

        if target_state_reason:
            message += f"target_state_reason: {target_state_reason}\n"

        if self.log_file():
            message += f"Instance log file: {self.log_file()}\n"

        if governor_status:
            assert leader
            message += f"""
Meanwhile governor is '{leader.name_or_port()}'
Governor loop status is: '{governor_status}'
"""

        if leader and leader != self and leader.log_file():
            message += f"Governor log file: {leader.log_file()}"

        if last_error:
            message += f"""
Last governor error is:
---
{yaml_lib.dump(last_error)}...
"""
        return message

    def wait_has_states(
        self,
        current_state: str,
        target_state: str,
        target: "Instance | None" = None,
    ):
        """Block until instance has the given states.
        Note that this seems similar to Instance.wait_online, but is a little bit
        different.
        """
        assert not (target == self and current_state == "Online" and target_state == "Online"), (
            "use Instance.wait_online() instead"
        )

        def check():
            (actual_current, _), (actual_target, _) = self.states(target, error_log_level=logging.WARNING)
            assert (actual_current, actual_target) == (current_state, target_state)

        Retriable(fatal=ProcessDead).call(check)

    def raft_term(self) -> int:
        """Get current raft `term`"""

        return self.call(".proc_raft_info")["term"]

    def raft_term_by_index(self, index: int) -> int:
        """Get raft `term` for entry with supplied `index`"""
        term = self.eval(
            """
            local entry = box.space._raft_log:get(...)
            if entry then
                return entry.term
            else
                return box.space._raft_state:get('term').value
            end
            """,
            index,
        )
        return term

    def raft_get_index(self) -> int:
        """Get current applied raft index"""
        return self.call(".proc_get_index")

    def raft_read_index(self, timeout: int | float = 10) -> int:
        """
        Perform the quorum read operation.
        See `crate::traft::node::Node::read_index`.
        """

        return self.call(
            ".proc_read_index",
            timeout,  # this timeout is passed as an argument
            timeout=timeout + 1,  # this timeout is for network call
        )[0]

    def raft_wait_index(self, target: int) -> int:
        """
        Wait until instance applies the `target` raft index.
        See `crate::traft::node::Node::wait_index`.
        """

        def make_attempt():
            remaining = max(get_test_deadline() - time.monotonic(), 1)
            return self.call(
                ".proc_wait_index",
                target,
                remaining,  # this timeout is passed as an argument
                timeout=remaining + 1,  # this timeout is for network call
            )

        index = Retriable().call(make_attempt)

        assert index is not None
        return index

    def raft_leader_id(self):
        return self.call(".proc_raft_leader_id")

    def raft_transfer_leadership(self, new_leader_id: int):
        """Ask this instance (must be the current leader) to transfer
        leadership to the given raft node. Retries until the transfer
        succeeds and the new leader is confirmed."""

        def do_transfer():
            status = self.call(".proc_raft_info")
            if status["state"] == "Leader":
                self.call(".proc_raft_transfer_leader", new_leader_id)
                status = self.call(".proc_raft_info")
            assert status["leader_id"] == new_leader_id, "leadership not yet transferred"

        Retriable().call(do_transfer)

    def raft_leader_uuid(self):
        return self.call(".proc_raft_leader_uuid")

    def get_vclock(self) -> Dict[int, int]:
        """Get current vclock"""

        return self.call(".proc_get_vclock")

    def wait_vclock(self, target: Dict[int, int], timeout: int | float = 10) -> int:
        """
        Wait until Tarantool vclock reaches the `target`. Returns the
        actual vclock. It can be equal to or greater than the target one.

        Raises:
            TarantoolError: on timeout
        """

        return self.call(
            "pico.wait_vclock",
            target,
            timeout,  # this timeout is passed as an argument
            timeout=timeout + 1,  # this timeout is for network call
        )

    def governor_progress(self) -> GovernorProgress:
        info = self.call(".proc_runtime_info_v2")["internal"]
        return GovernorProgress(self, info["governor_step_counter"])

    def get_governor_status(self) -> Tuple[str, int]:
        info = self.call(".proc_runtime_info_v2")["internal"]
        actual_status = info["governor_loop_status"]
        if actual_status == "not a leader":
            raise NotALeader("not a leader")

        step_counter = info["governor_step_counter"]
        return actual_status, step_counter

    def grant_privilege(self, user, privilege: str, object_type: str, object_name: Optional[str] = None):
        if privilege == "execute" and object_type == "role":
            self.sql(f'GRANT "{object_name}" TO "{user}"', sudo=True)
        elif object_name:
            self.sql(
                f'GRANT {privilege} ON {object_type} "{object_name}" TO "{user}"',
                sudo=True,
            )
        else:
            self.sql(f'GRANT {privilege} {object_type} TO "{user}"', sudo=True)

    def revoke_privilege(self, user, privilege: str, object_type: str, object_name: Optional[str] = None):
        if privilege == "execute" and object_type == "role":
            self.sql(f'REVOKE "{object_name}" FROM "{user}"', sudo=True)
        elif object_name:
            self.sql(
                f'REVOKE {privilege} ON {object_type} "{object_name}" FROM "{user}"',
                sudo=True,
            )
        else:
            self.sql(f'REVOKE {privilege} {object_type} FROM "{user}"', sudo=True)

    def start_and_wait(self) -> None:
        self.start()
        self.wait_online()

    def set_service_password(self, password: str):
        if not self.instance_dir:
            raise ValueError("instance_dir must be set before setting the service password")

        cookie_file = os.path.join(self.instance_dir, ".picodata-cookie")
        self._service_password = password
        self.service_password_file = cookie_file
        os.makedirs(os.path.dirname(cookie_file), exist_ok=True)
        with open(self.service_password_file, "w") as f:
            f.write(self._service_password)
        os.chmod(self.service_password_file, 0o600)

    def set_config_file(self, config_path: str):
        self.config_path = config_path

    def setup_logging(self, log_to_console: bool | None, log_to_file: bool | None, env_instance_log: str | None):
        # Choose default values for options
        if env_instance_log:
            assert env_instance_log in ["file", "console", "both", "none"], (
                "invalid value for INSTANCE_LOG environment variable"
            )
            if log_to_file is None:
                log_to_file = env_instance_log in ["file", "both"]
            if log_to_console is None:
                log_to_console = env_instance_log in ["console", "both"]
        else:
            # By default log to file
            if log_to_file is None:
                log_to_file = True
            # By default log to console
            if log_to_console is None:
                log_to_console = True

        assert isinstance(log_to_console, bool)
        assert isinstance(log_to_file, bool)

        if log_to_file and log_to_console:
            self.env["PICODATA_LOG"] = f"|tee -a {self.instance_dir}/picodata.log >&2"
        elif log_to_file:
            self.env["PICODATA_LOG"] = f"{self.instance_dir}/picodata.log"
        elif not log_to_console:
            self.env["PICODATA_LOG"] = "/dev/null"

    def log_file(self) -> Path | None:
        if self._log_file:
            return self._log_file

        if not self._instance_dir:
            return None

        log_file = self._instance_dir / "picodata.log"
        if not os.path.exists(log_file):
            return None

        self._log_file = log_file
        return self._log_file

    @property
    def service_password(self) -> Optional[str]:
        if self.service_password_file is None:
            return None
        if not os.path.exists(self.service_password_file):
            return None
        with open(self.service_password_file, "r") as f:
            password = f.readline()
            if password.endswith("\n"):
                password = password[:-1]
        return password

    def change_executable(
        self,
        to: Executable,
        expected_log: str | None = None,
    ) -> None:
        log.info(
            f"Instance.change_executable({self.name}, from={self.executable.version}, to={to}, expected_log={expected_log})"
        )

        (_, incarnation), _ = self.states()
        self.terminate(kill_after_seconds=_DEFAULT_TIMEOUT)
        self.executable = to
        if expected_log is not None:
            self.fail_to_start(expected_log=expected_log)
            return

        self.start()

        # Specifiy an incarnation explicitly to make sure instance is
        # reinitialized correctly even if it turned off non-gracufully without
        # updating it's state ot Offline
        self.wait_online(expected_incarnation=incarnation + 1)

    def prepare_instance_for_iproto_tls(self):
        self.iproto_tls_enabled = True
        self.iproto_tls_cert = str(SSL_DIR / "server-with-ext.crt")
        self.iproto_tls_key = str(SSL_DIR / "server.key")
        self.iproto_tls_ca = str(SSL_DIR / "combined-ca.crt")
        self.iproto_tls = (
            Path(self.iproto_tls_cert),
            Path(self.iproto_tls_key),
            Path(self.iproto_tls_ca),
        )


CLUSTER_COLORS = (
    ColorCode.Cyan,
    ColorCode.Yellow,
    ColorCode.Green,
    ColorCode.Magenta,
    ColorCode.Blue,
    ColorCode.IntenseCyan,
    ColorCode.IntenseYellow,
    ColorCode.IntenseGreen,
    ColorCode.IntenseMagenta,
    ColorCode.IntenseBlue,
)


@dataclass
class Cluster:
    name: str
    data_dir: str
    base_host: str
    port_distributor: PortDistributor
    instances: list[Instance] = field(default_factory=list)
    config_path: str | None = None
    service_password: str | None = None
    service_password_file: str | None = None
    share_dir: str | None = None

    # Instance which can be used for interaction with the cluster. It is cached
    # so that we don't have to do expensive RPC to figure out an instance to
    # connect to
    peer: Instance | None = None

    registry: Optional[Registry] = None

    # Per-test timeout from pytest-timeout plugin.
    # Used to set ALTER SYSTEM sql_ddl_timeout after cluster starts.
    pytest_timeout: int | float | None = None

    # Tests which assert on governor reaction timing must opt out of the CI
    # timeout tuning done in `wait_online`, otherwise the governor is too slow
    # to react and such tests hit the pytest timeout. Tests which assert on the
    # default values of the tuned parameters must opt out as well.
    tune_timeouts: bool = True

    def __repr__(self):
        ports = ",".join(str(i.port) for i in self.instances)
        return f'Cluster("{self.base_host}:{{{ports}}}", n={len(self.instances)})'

    def __getitem__(self, item: int) -> Instance:
        return self.instances[item]

    def set_unique_configs_for_instances(
        self,
        *,
        init_replication_factor: int | None = None,
        share_dir_path: Path | None = None,
        default_bucket_count: int | None = None,
    ):
        """Set instance config based on unique instance fields.

        Initially after cluster deploy each instance is pointing to the single
        cluster config file. This function is called after all instances deployment
        in order to set unique config for each instance.
        """

        # Generate default config.
        executable = picodata_executable_path()
        data = subprocess.check_output([executable, "config", "default"])
        default_config = data.decode()
        config_yaml_obj = yaml_lib.safe_load(default_config)

        for i in self.instances:
            config_yaml_obj_i = config_yaml_obj

            if default_bucket_count is not None:
                config_yaml_obj_i["cluster"]["default_bucket_count"] = default_bucket_count
                for tier_cfg in config_yaml_obj_i["cluster"]["tier"].values():
                    tier_cfg["bucket_count"] = default_bucket_count

            if share_dir_path:
                config_yaml_obj_i["instance"]["share_dir"] = str(share_dir_path)

            config_yaml_obj_i["instance"]["admin_socket"] = str(os.path.join(i.instance_dir, "admin.sock"))
            config_yaml_obj_i["instance"]["name"] = i.name
            config_yaml_obj_i["instance"]["replicaset_name"] = i.replicaset_name
            config_yaml_obj_i["instance"]["tier"] = i.tier
            config_yaml_obj_i["instance"]["instance_dir"] = str(i.instance_dir)
            config_yaml_obj_i["instance"]["wal_dir"] = str(i.instance_dir)
            config_yaml_obj_i["instance"]["memtx"]["dir"] = str(i.instance_dir)
            config_yaml_obj_i["instance"]["vinyl"]["dir"] = str(i.instance_dir)
            config_yaml_obj_i["instance"]["backup_dir"] = str(i.backup_dir)
            config_yaml_obj_i["instance"]["iproto"]["listen"] = i.iproto_listen
            config_yaml_obj_i["instance"]["iproto"]["advertise"] = i.iproto_listen
            if init_replication_factor:
                config_yaml_obj_i["cluster"]["default_replication_factor"] = init_replication_factor

                if i.tier:
                    tier_to_set = i.tier
                else:
                    tier_to_set = "default"
                config_yaml_obj_i["cluster"]["tier"][tier_to_set]["replication_factor"] = init_replication_factor
            config_yaml_obj_i["instance"]["peer"] = [i.iproto_listen]
            config_yaml_obj_i["instance"]["pgproto"]["listen"] = i.pg_listen
            config_yaml_obj_i["instance"]["pgproto"]["advertise"] = i.pg_listen
            config_yaml_obj_i["instance"]["http"]["listen"] = i.http_listen
            config_yaml_obj_i["instance"]["http"]["advertise"] = i.http_listen

            config_path = os.path.join(i.instance_dir, "picodata.yaml")
            with open(config_path, "w") as f:
                yaml_lib.safe_dump(config_yaml_obj_i, f, default_flow_style=False)

            i.set_config_file(config_path)

    def version(self) -> Version:
        query = """
            SELECT value
            FROM _pico_property
            WHERE key = 'cluster_version';
        """
        [[cluster_version]] = self.leader().sql(query)
        return parse_version_exc(cluster_version)

    def restore(
        self,
        backup_path: str,
        masters_number: int | None = None,  # Passed for rebalancer awaiting.
        *,
        is_absolute: bool | None = None,
        config_name: str | None = None,
    ):
        """Clusterwide restore.

        Should be used as a landmark for creation of ansible role
        responsible for clusterwide restore.
        """

        def get_instance_full_backup_path(i: Instance):
            if is_absolute:
                i_backup_full_path = backup_path
            else:
                backup_dir = i.backup_dir
                i_backup_full_path = os.path.join(backup_dir, backup_path)
            return i_backup_full_path

        def restore_instance(i: Instance):
            i_backup_full_path = get_instance_full_backup_path(i)
            log.info(f"executing: `picodata restore` on instance {i} and backup path {i_backup_full_path}")
            try:
                command = [
                    i.executable.command,
                    "restore",
                    "--path",
                    i_backup_full_path,
                    *(["--config", config_name] if config_name is not None else []),
                ]

                # TODO: See https://git.picodata.io/core/picodata/-/issues/2187.
                subprocess.check_output(command, stderr=subprocess.PIPE)
            except subprocess.CalledProcessError as e:
                raise CommandFailed(e.stdout, e.stderr) from e

        # For each instance in cluster check that it contains needed backup dir.
        # Probably clusterwide restore is executed on a cluster with different number of
        # instances.
        #
        # TODO: At that moment we know the topology of
        #       * current cluster
        #       * cluster from which backup is taken
        #       We should also compare them and throw error
        #       in case they differ.
        #       See https://git.picodata.io/core/picodata/-/issues/2188.
        for i in self.instances:
            i_backup_full_path = get_instance_full_backup_path(i)
            assert os.path.exists(i_backup_full_path), (
                f"Backup does not exist on the path: {i_backup_full_path} for {i}"
            )

        # Stop all instances
        self.terminate()

        # Call `picodata restore` on each instance
        for i in self.instances:
            restore_instance(i)

        # Wait until all buckets are known and vshard functions normally.
        # TODO: The reason of adding crawlers waiting is that
        #       vshard is not initialized sometimes before
        #       `wait_until_instance_has_this_many_active_buckets` call.
        #       Why`wait_online` doesn't help with that?
        #       See https://git.picodata.io/core/picodata/-/issues/2188.
        log_crawlers = []

        # Back instacnes to live
        for i in self.instances:
            i.start()
        for i in self.instances:
            if i.replicaset_master_name() == i.name:
                lc = log_crawler(i, "Discovery enters idle mode, all buckets are known")
                log_crawlers.append(lc)

        # During a cold restart raft leader is not known and every instance will
        # try promoting itself after a random timeout. It's possible that a
        # split vote will happen and prolong the election longer than the
        # default wait_online() timeout. So we wait for the election to finish
        # explicitly
        self.wait_leader_elected()
        for i in self.instances:
            i.wait_online()

        for lc in log_crawlers:
            lc.wait_matched()

        # Wait for rebalance to complete
        if masters_number:
            for i in self.instances:
                if i.replicaset_master_name() == i.name:
                    self.wait_until_instance_has_this_many_active_buckets(i, int(3000 / masters_number))

    def deploy(
        self,
        *,
        instance_count: int,
        init_replication_factor: int | None = None,
        tier: str | None = None,
        service_password: str | None = None,
        audit: bool | str = True,
        wait_online: bool = True,
        executable: Executable | None = None,
    ) -> list[Instance]:
        """Deploy a cluster of instances.

        The instances are deployed without any guaranteed order.
        If an ascending order by name is required,
        sort the resulting list using the instance's name attribute.
        """
        assert not self.instances, "Already deployed"

        if not service_password:
            service_password = "password"

        self.set_service_password(service_password)

        if executable is None:
            executable = Executable.current()

        for _ in range(instance_count):
            self.add_instance(
                wait_online=False,
                tier=tier,
                init_replication_factor=init_replication_factor,
                audit=audit,
                executable=executable,
            )

        if wait_online:
            self.wait_online()
            # We've currently working on a new sharding system and one of the
            # good things about it is that when joining new instances to the
            # cluster governor will make sure the buckets are rebalanced before
            # the instance's state changes to Online. So let's start getting used
            # to that niceness by emulating it in our testing harness.
            if self.instances:
                self.wait_until_buckets_balanced(ignore_if_not_ready=True)

        return self.instances

    def reset(self):
        self.kill()
        self.remove_data()
        self.instances = []
        self.peer = None

    def wait_online(self, timeout: int = WAIT_ONLINE_TIMEOUT) -> list[Instance]:
        log.info(f"Cluster.wait_online(timeout={timeout})")
        for instance in self.instances:
            instance.start()

        deadline = time.time() + timeout

        not_online = self.instances[:]
        while not_online:
            if len(not_online) == 1:
                instance = not_online.pop()
                instance.wait_online(timeout=deadline - time.time())
                break

            i = 0
            while i < len(not_online):
                instance = not_online[i]
                try:
                    instance.wait_online(timeout=0.2)
                    not_online.pop(i)
                except ProcessDead as e:
                    raise e from e
                except Exception as e:
                    if time.time() > deadline:
                        for instance in self.instances:
                            instance.check_process_alive()
                        raise e from e
                    else:
                        # This instance is not yet online, check if maybe one
                        # of the others is dead
                        i += 1

        log.info(f" {self} deployed ".center(80, "="))

        # For stability in loaded CI increase various timeouts close to pytest-timeout value.
        # Setting timeouts with ALTER SYSTEM so that tests don't need to hardcode OPTION(TIMEOUT = N)
        # for ddl timeout and manually tweak other timeouts that cant be set per query.
        # The per-attempt governor RPC timeouts are kept below the rest, so that a stuck
        # RPC times out and logs the receiver's reason while the test is still running.
        # pytest-timeout counts from the start of the test while these count from the
        # start of the query, so they need a gap to expire first.
        if self.tune_timeouts and self.pytest_timeout and self.instances:
            for timeout_parameter_name, timeout_value in [
                ("sql_ddl_timeout", self.pytest_timeout),
                ("governor_ddl_rpc_timeout", self.pytest_timeout - 10),
                ("governor_plugin_rpc_timeout", self.pytest_timeout - 10),
            ]:
                # check if parameter exists (supported on this version of picodata - important for rolling tests)
                res = self.instances[0].sql(
                    f"SELECT key FROM _pico_db_config WHERE key='{timeout_parameter_name}'",
                )
                if not res:
                    continue

                self.instances[0].sql(
                    f"ALTER SYSTEM SET {timeout_parameter_name} = {timeout_value}",
                    sudo=True,
                )

        return self.instances

    def wait_governor_status(
        self,
        expected_status: str,
        old_progress: GovernorProgress | None = None,
    ) -> GovernorProgress:
        log.info(f"Cluster.wait_governor_status({self}, '{expected_status}', old_progress={old_progress})")

        assert expected_status != "not a leader", "use another function"

        def impl():
            leader = self.leader()
            actual_status, step_counter = leader.get_governor_status()
            # step_counter is only comparable to a reading taken from the
            # same instance. If leadership has moved elsewhere since
            # old_progress was recorded -- gracefully (Plan::TransferLeadership)
            # or via a crash -- that's already sufficient evidence of
            # progress, so the comparison is skipped instead of being run
            # against an unrelated instance's counter.
            if old_progress and old_progress.leader is leader:
                assert old_progress.step_counter != step_counter

            assert actual_status == expected_status

            return GovernorProgress(leader, step_counter)

        return Retriable(fatal=(NotALeader, ProcessDead)).call(impl)

    def set_config_file(self, config: dict | None = None, yaml: str | None = None):
        assert config or yaml
        assert self.config_path is None

        self.config_path = self.data_dir + "/picodata.yaml"

        if config:
            yaml = yaml_lib.dump(config, default_flow_style=False)

        assert yaml
        with open(self.config_path, "w") as yaml_file:
            yaml_file.write(yaml)

    def set_share_dir(self, share_dir: str):
        self.share_dir = share_dir

        for i in self.instances:
            i.share_dir = share_dir

    def set_service_password(self, service_password: str):
        self.service_password = service_password
        self.service_password_file = os.path.join(self.data_dir, ".picodata-cookie")
        with open(self.service_password_file, "w") as f:
            f.write(service_password)
        os.chmod(self.service_password_file, 0o600)

    def add_instance(
        self,
        wait_online=True,
        peers: list[str] | None = None,
        name: str | None = None,
        replicaset_name: str | None = None,
        failure_domain=dict(),
        init_replication_factor: int | None = None,
        tier: str | None = None,
        audit: bool | str = True,
        pg_port: int | None = None,
        service_password: str | None = None,
        backup_dir: Path | None = None,
        log_to_console: bool | None = None,
        log_to_file: bool | None = None,
        executable: Executable | None = None,
        timeout: int | float = WAIT_ONLINE_TIMEOUT,
    ) -> Instance:
        """Add an `Instance` into the list of instances of the cluster and wait
        for it to attain Online grade unless `wait_online` is `False`.

        `name` specifies how the instance's name is generated in the
        following way:

        - if `name` is a string, it will be used as a value for the
          `--instance-name` command-line option.

        - if `name` is None, cluster will automatically generate a name for instance
        """

        port = self.port_distributor.get()
        if not self.instances:
            bootstrap_port = port
        else:
            assert isinstance(self.instances[0].port, int)  # for mypy
            bootstrap_port = self.instances[0].port

        # NOTE: because we literally skip the redefinition
        # of a pgproto port at the config stage, we have to
        # pass them manually and check it's correctness
        if pg_port is None:
            pg_port = self.port_distributor.get()
            if bootstrap_port == pg_port or port == pg_port:
                pg_port = self.port_distributor.get()

        http_port = self.port_distributor.get()
        if bootstrap_port == http_port or port == http_port:
            http_port = self.port_distributor.get()

        instance_dir = self.choose_instance_dir(name or str(port))

        if log_to_file:
            os.makedirs(instance_dir)

        if executable is None:
            executable = Executable.current()

        instance = Instance(
            executable=executable,
            cwd=self.data_dir,
            cluster_name=self.name,
            name=name,
            replicaset_name=replicaset_name,
            _instance_dir=instance_dir,
            _backup_dir=backup_dir,
            share_dir=self.share_dir,
            host=self.base_host,
            port=port,
            pg_host=self.base_host,
            pg_port=pg_port,
            http_host=self.base_host,
            http_port=http_port,
            peers=peers or [f"{self.base_host}:{bootstrap_port}"],
            color_code=CLUSTER_COLORS[len(self.instances) % len(CLUSTER_COLORS)],
            failure_domain=failure_domain,
            init_replication_factor=init_replication_factor,
            tier=tier,
            config_path=self.config_path,
            audit=audit,
            cluster=self,
            pytest_timeout=self.pytest_timeout,
        )

        instance.setup_logging(log_to_console, log_to_file, os.getenv("INSTANCE_LOG"))

        if service_password:
            instance.set_service_password(service_password)
        elif self.service_password:
            instance.set_service_password(self.service_password)

        # Tweak the on_shutdown timeout so that tests don't run for too long
        instance.env["PICODATA_INTERNAL_ON_SHUTDOWN_TIMEOUT"] = "5"

        self.instances.append(instance)

        if wait_online:
            instance.start()
            instance.wait_online(timeout=timeout)

        return instance

    def fail_to_add_instance(
        self,
        peers=None,
        name: str | None = None,
        failure_domain=dict(),
        init_replication_factor: int | None = None,
        tier: str = "storage",
    ):
        instance = self.add_instance(
            wait_online=False,
            peers=peers,
            name=name,
            failure_domain=failure_domain,
            init_replication_factor=init_replication_factor,
            tier=tier,
        )
        self.instances.remove(instance)
        instance.fail_to_start()

    def kill(self):
        log.info("Cluster.kill()")
        for instance in self.instances:
            instance.kill()

    def terminate(self, on_shutdown_timeout: int | None = None):
        log.info("Cluster.terminate()")
        errors = []

        try:
            # Start graceful shutdown on all instances
            for instance in reversed(self.instances):
                try:
                    instance.start_termination(on_shutdown_timeout=on_shutdown_timeout)
                except Exception as e:
                    errors.append(e)

            # Await graceful shutdown of all instances, kill after the timeout
            for instance in reversed(self.instances):
                try:
                    instance.await_termination()
                except Exception as e:
                    errors.append(e)
        except KeyboardInterrupt:
            for instance in reversed(self.instances):
                instance.kill()

        if errors:
            if len(errors) == 1:
                raise errors[0] from errors[0]
            else:
                raise Exception(errors)

    def remove_data(self):
        shutil.rmtree(self.data_dir)

    def expel(
        self,
        target: Instance,
        peer: Instance | None = None,
        force: bool = False,
        timeout: int = 30,
    ):
        log.info(f"Cluster.expel({target})")

        peer = self.leader(peer)
        assert self.service_password_file, "cannot expel without pico_service password"

        picodata_expel(peer=peer, target=target, password_file=self.service_password_file, force=force, timeout=timeout)

    def raft_wait_index(self, index: int):
        """
        Waits for all peers to commit an entry with index `index`.
        """
        assert type(index) is int
        for instance in self.instances:
            if instance.process is not None:
                instance.raft_wait_index(index)

    def create_table(self, params: dict, timeout: float = 10.0):
        """
        DEPRECATED: use Instance.sql(...) instead of this function.

        Creates a table. Waits for all online peers to be aware of it.
        """
        index = self.leader().create_table(params, timeout)
        self.raft_wait_index(index)

    def drop_table(self, space: int | str, timeout: float = 10.0):
        """
        DEPRECATED: use Instance.sql(...) instead of this function.

        Drops the space. Waits for all online peers to be aware of it.
        """
        index = self.leader().drop_table(space, timeout)
        self.raft_wait_index(index)

    def abort_ddl(self, timeout: float = 10.0):
        """
        Aborts a pending ddl. Waits for all peers to be aware of it.
        """
        index = self.leader().abort_ddl(timeout)
        self.raft_wait_index(index)

    def batch_cas(
        self,
        ops: List,
        index: int | None = None,
        term: int | None = None,
        ranges: List[CasRange] | None = None,
        instance: Instance | None = None,
        user: str | None = None,
        password: str | None = None,
    ) -> tuple[int, int, int]:
        instance = self.leader(instance)

        predicate_ranges = []
        if ranges is not None:
            for range in ranges:
                predicate_ranges.append(
                    dict(
                        table=range.table,
                        key_min=range.key_min,
                        key_max=range.key_max,
                    )
                )

        predicate = dict(
            index=index,
            term=term,
            ranges=predicate_ranges,
        )

        return instance.call("pico.batch_cas", dict(ops=ops), predicate, user=user, password=password)

    def leader(self, peer: Instance | None = None, timeout: int | float | None = None) -> Instance:
        raft_info = None
        if peer:
            try:
                raft_info = peer.call(".proc_raft_info", timeout=timeout)
                self.peer = peer
            except (ProcessDead, ConnectionRefusedError):
                pass

        if not raft_info and self.peer:
            try:
                raft_info = self.peer.call(".proc_raft_info", timeout=timeout)
            except (ProcessDead, ConnectionRefusedError):
                self.peer = None

        if not raft_info:
            for instance in self.instances:
                try:
                    raft_info = instance.call(".proc_raft_info", timeout=timeout)
                    self.peer = instance
                    break
                except (ProcessDead, ConnectionRefusedError):
                    pass

        assert raft_info, "no instances alive, are you sure the cluster is deployed?"

        assert self.peer
        if raft_info["state"] == "Leader":
            return self.peer

        connection_type = "iproto"
        leader_id = raft_info["leader_id"]
        if leader_id == 0:
            # Do not use `assert` because Cluster.wait_has_states considers
            # AssertionError to be fatal, but in this case we just want to retry
            raise Exception("leader unknown")

        [[leader_address]] = self.peer.sql(
            "SELECT address FROM _pico_peer_address WHERE raft_id = ? and connection_type = ?",
            leader_id,
            connection_type,
            timeout=timeout,
        )
        self.peer = self.get_instance_by_address(leader_address)
        return self.peer

    def wait_leader_elected(self, instances: list["Instance"] | None = None) -> "Instance":
        """Wait until one of the given instances becomes the raft leader.
        If instances is None, checks all alive instances in the cluster.
        Returns the leader instance."""

        if instances is None:
            return Retriable().call(self.leader)

        def check():
            for i in instances:
                status = i.call(".proc_raft_info")
                if status["leader_id"] != 0:
                    for candidate in instances:
                        if candidate.call(".proc_raft_info")["state"] == "Leader":
                            return candidate
            assert False, "no leader elected yet"

        return Retriable().call(check)

    def cas(
        self,
        op_kind: Literal["insert", "replace", "delete", "update"],
        table: str,
        tuple: Tuple | List | None = None,
        *,
        key: Tuple | List | None = None,
        ops: Tuple | List | None = None,
        index: int | None = None,
        term: int | None = None,
        ranges: List[CasRange] | None = None,
        # If specified find leader via this instance
        peer: Instance | None = None,
        user: str | None = None,
    ) -> tuple[int, int]:
        """
        Performs a clusterwide compare and swap operation.

        E.g. it checks the `predicate` on leader and if no conflicting entries were found
        appends the `op` to the raft log and returns its index.

        Calling this operation will route CaS request to a leader.
        """

        leader = self.leader(peer)

        # ADMIN by default
        user_id = 1
        if user:
            [[user_id]] = leader.sql("SELECT id FROM _pico_user WHERE name = ?", user)
            user_id = int(user_id)

        return leader.cas(
            op_kind,
            table,
            tuple,
            key=key,
            ops=ops,
            index=index,
            term=term,
            ranges=ranges,
            user=user_id,
        )

    def get_instance_by_address(self, address: str) -> Instance:
        host, port = address.split(":", maxsplit=1)
        port = int(port)  # type: ignore

        for instance in self.instances:
            if instance.host == host and instance.port == port:
                return instance

        raise RuntimeError(f"no instance listenning on {host}:{port}")

    def wait_until_buckets_balanced(
        self,
        exclude: list[Instance] | None = None,
        ignore_if_not_ready: bool = False,
    ):
        """
        Wait until every instance in each tier holds an equal share of buckets.

        The uniform per-instance bucket count for a tier is
        computed as `tier.bucket_count // tier.replicaset_count`.

        Assumes all replicasets within a tier have equal vshard weight.
        With weighted replicasets introduced, vshard will distribute
        buckets non-uniformly and this function will timeout.

        Raises if the cluster has no instances, or any tier's bucket
        count is not evenly divisible by its replicaset count.

        For more information, see `vshard/replicaset.lua:cluster_calculate_etalon_balance`.
        """
        if len(self.instances) == 0:
            raise ValueError("cluster has no instances")

        # A leader should have the most actual info. Thus, let's use it.
        leader = Retriable().call(Cluster.leader, self)

        # Make a "tier -> name" mapping to avoid spamming with SELECTs.
        instance_mapping = dict(leader.sql("SELECT name, tier FROM _pico_instance"))

        # Collect per-tier aggregates in one shot. Note that the inner join
        # drops tiers with zero replicasets, which guards the division below.
        tier_info = leader.sql("""
            SELECT t.name, t.bucket_count, COUNT(r.name), t.vshard_bootstrapped
            FROM _pico_tier t
            JOIN _pico_replicaset r ON r.tier = t.name
            GROUP BY t.name, t.bucket_count;
        """)

        # Resolve each tier's expected per-instance bucket count.
        bucket_info = {}
        for name, bucket_count, replicaset_count, vshard_bootstrapped in tier_info:
            if bucket_count == 0:
                # Bucketless tiers don't need rebalancing
                continue

            if bucket_count % replicaset_count != 0:
                error = f"tier {name} cannot spread buckets that are not evenly divisible"
                hint = f"{bucket_count} buckets across {replicaset_count} replicasets"
                raise ValueError(f"{error}: {hint}")

            bucket_info[name] = (bucket_count // replicaset_count, vshard_bootstrapped)

        # Poll each non-excluded instance against its tier's expected share.
        for instance in self.instances:
            if exclude is None or instance not in exclude:
                tier = instance_mapping[instance.name]
                info = bucket_info.get(tier)
                if not info:
                    # Bucketless tier
                    continue

                buckets, vshard_bootstrapped = info

                if not vshard_bootstrapped:
                    if ignore_if_not_ready:
                        continue
                    assert vshard_bootstrapped, f"tier: {tier}"

                self.wait_until_instance_has_this_many_active_buckets(instance, buckets)

    def wait_until_instance_has_this_many_active_buckets(
        self,
        i: Instance,
        expected: int,
        timeout: int | None = None,
    ):
        if timeout is None:
            timeout = _DEFAULT_TIMEOUT

        attempt = 1
        deadline = time.time() + timeout
        previous_active = None

        rows = self.leader().sql("SELECT name, bucket_count FROM _pico_tier")
        bucket_count_by_tier = {tier: bucket_count for tier, bucket_count in rows}

        while True:
            instances_with_rebalancer = []
            for j in self.instances:
                if not j.process:
                    continue
                if bucket_count_by_tier[j.tier] == 0:
                    continue
                has_rebalancer = j.eval(
                    """
                    local unknown_buckets = 0
                    for _, router in pairs(pico.router) do
                        -- The discovery fiber is responsible for updating the
                        -- router's bucket to replicaset mapping cache.
                        router:discovery_wakeup()
                        unknown_buckets = unknown_buckets + router:info().bucket.unknown
                    end

                    --- Nudge router discovery forward; don't consider rebalance complete
                    --- until all routers have discovered their bucket assignments.
                    if unknown_buckets ~= 0 then
                        return false
                    end

                    -- The recovery and gc fibers handle any buckets left in a transitionary state
                    -- in case rebalancing process got stopped abruptly. This can happen for example
                    -- if an instance is joined while rebalancing is in progress.
                    vshard.storage.recovery_wakeup()
                    vshard.storage.garbage_collector_wakeup()

                    if vshard.storage.internal.rebalancer_fiber ~= nil then
                        -- vshard considers the cluster balanced while every replicaset
                        -- is within `rebalancer_disbalance_threshold` (1% by default) of
                        -- its etalon, but we wait for the exact etalon. A transfer can
                        -- be cut short near its end, e.g. a vshard reconfiguration (an
                        -- instance joining) fails the in-flight bucket_send with
                        -- OBJECT_IS_OUTDATED, and the leftover few buckets would then
                        -- never be moved. Make the rebalancer move them. The next
                        -- vshard.storage.cfg restores the configured threshold.
                        vshard.storage.internal.rebalancer_disbalance_threshold = 0

                        -- The rebalancer fiber is responsible for sending sharded
                        -- data between storages.
                        vshard.storage.rebalancer_wakeup()
                        return true
                    end
                    return false
                """
                )
                if has_rebalancer:
                    instances_with_rebalancer.append(j.name or j.port)
            if len(instances_with_rebalancer) > 1:
                log.error(f"multiple instances are running vshard rebalancer: {instances_with_rebalancer}")

            actual_active = Retriable().call(lambda: i.call("vshard.storage.info")["bucket"]["active"])
            if actual_active == expected:
                return

            log.warning(
                f"\x1b[33mwaiting for bucket rebalancing on {i.name}, was: {previous_active}, became: {actual_active} (#{attempt})\x1b[0m"  # noqa: E501
            )

            if actual_active == previous_active:
                if time.time() > deadline:
                    if len(instances_with_rebalancer) == 0:
                        message = "vshard.rebalancer is not running anywhere!"
                    elif len(instances_with_rebalancer) == 1:
                        message = f"vshard.rebalancer is lagging (running on {instances_with_rebalancer[0]})"
                    else:
                        message = f"more than 1 vshard.rebalancer: {instances_with_rebalancer}"
                    log.error(f"vshard.storage.info.bucket.active stopped changing: {message}")
                    assert actual_active == expected, message

                attempt += 1
            else:
                # Something changed -> reset retry counter
                attempt = 1

            previous_active = actual_active

            time.sleep(0.5)

    def wait_has_states(
        self,
        target: "Instance | None",
        current_state: str,
        target_state: str,
    ):
        def do_attempt():
            leader = self.leader()
            leader.wait_has_states(current_state, target_state, target=target)

        # This retriable call is needed so that we can handled leader changes
        Retriable(fatal=AssertionError).call(do_attempt)

    def masters(self) -> List[Instance]:
        leader = self.leader()
        master_names = leader.sql("SELECT current_master_name FROM _pico_replicaset")
        master_names = set(name for [name] in master_names)
        ret = []
        for instance in self.instances:
            if instance.name in master_names:
                ret.append(instance)

        return ret

    def replicaset_instances(
        self, replicaset_name: str | None = None, tier: str | None = None
    ) -> tuple[Instance, list[Instance]]:
        """Returns a pair of (replicaset master, list of other replicas) for a given replicaset."""
        assert replicaset_name or tier, "one of these must be supplied"

        [[master_name]] = self.leader().sql(
            "SELECT current_master_name FROM _pico_replicaset WHERE name = ? OR tier = ?", replicaset_name, tier
        )

        master = next(i for i in self.instances if i.name == master_name)
        replicas = [
            i
            for i in self.instances
            if (i.replicaset_name == replicaset_name or i.tier == tier) and i.name != master_name
        ]
        return master, replicas

    def master_change_counter(self, replicaset_name: str) -> int:
        """Returns _pico_replicaset.master_change_counter for the given replicaset."""
        [[v_master]] = self.leader().sql(
            "SELECT master_change_counter FROM _pico_replicaset WHERE name = ?", replicaset_name
        )
        return v_master

    def grant_box_privilege(self, user, privilege: str, object_type: str, object_name: Optional[str] = None):
        """
        Sometimes in our tests we go beyond picodata privilege model and need
        to grant priveleges on something that is not part of the picodata access control model.
        For example execute access on universe mainly needed to invoke functions.
        """
        for instance in self.masters():
            instance.eval(
                """
                box.session.su("admin")
                user, privilege, object_type, object_name = ...
                return box.schema.user.grant(user, privilege, object_type, object_name)
                """,
                [user, privilege, object_type, object_name],
            )

    def choose_instance_dir(self, wanted_name: str) -> Path:
        wanted_path = f"{self.data_dir}/{wanted_name}"

        candidate = wanted_path
        n = 2
        while os.path.exists(candidate):
            candidate = f"{wanted_path}-{n}"
            n += 1

        return Path(candidate)

    def check_health(
        self,
        exclude: list[Instance] | None = None,
        error: ExpectedError | None = None,
        homogeneous: bool = True,
    ) -> None:
        from framework.health_check import HealthCheck

        if exclude is None:
            exclude = []

        HealthCheck(
            cluster=self,
            exclude=exclude,
            error=error,
            homogeneous=homogeneous,
        ).perform()

    def change_executable(
        self,
        to: Executable,
        error: str | None = None,
    ):
        for instance in self.instances:
            instance.change_executable(to, error)
        self.wait_governor_status("idle")

    def pick_random_instance(
        self,
        exclude: List[Instance] = list(),
    ) -> Instance:
        index = randint(0, len(self.instances) - 1)
        pick = self.instances[index]
        if pick not in exclude:
            return pick
        else:
            return self.pick_random_instance(exclude)


def picodata_expel(
    *, peer: Instance, target: Instance, password_file: str | None, force: bool = False, timeout: int = 30
):
    """Run `picodata expel` with specified parameters.
    This function is only needed for a couple of tests which explicitly check
    what happens based on different peer/target combinations.

    In general using `Cluster.expel` is nicer.
    """
    # Scale for slow environments (e.g. ASan builds), no-op in a normal run.
    timeout = int(timeout * TIMEOUT_SCALE)
    target_info = peer.instance_info(target)
    target_uuid = target_info["uuid"]

    assert password_file, "service password file is needed for expel to work"

    # fmt: off
    command: list[str] = [
        peer.executable.command, "expel",
        "--peer", f"pico_service@{peer.iproto_listen}",
        "--password-file", password_file,
        *(["--force"] if force else []),
        "--timeout", str(timeout),
        target_uuid,
    ]
    # fmt: on

    log.info(f"executing: {command}")
    try:
        subprocess.check_output(
            command,
            # NOTE: even though we're redirecting stdin, picodata will still
            # attempt to read the password from the tty (this is a feature, not
            # a bug). For this reason we must provide the serivce password file.
            stdin=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            # Increase the timeout so that we have a chance of receiving the
            # timeout error from picodata
            cwd=peer.cwd,
            timeout=timeout + 10,
        )
    except subprocess.CalledProcessError as e:
        raise CommandFailed(e.stdout, e.stderr) from e


def allow_view_ddl(*instances: "Instance") -> None:
    """
    Let a user run CREATE VIEW and DROP VIEW on the instances. Only the
    system catalog upgrade can run these statements without the injection.
    """
    for instance in instances:
        # The variable arms the injection again after a restart.
        instance.env[f"{ERROR_INJECTION_ENV_PREFIX}ALLOW_USER_VIEW_DDL"] = "1"
        instance.call("pico._inject_error", "ALLOW_USER_VIEW_DDL", True)


@pytest.fixture(scope="session")
def cargo_build_fixt(pytestconfig: pytest.Config) -> None:
    enable_webui = pytestconfig.getoption("--with-webui")
    perform_cargo_build(bool(enable_webui))
    copy_testable_plugins()


@pytest.fixture(scope="class")
def class_tmp_dir(tmpdir_factory):
    return tmpdir_factory.mktemp("tmp")


@pytest.fixture(scope="class")
def cluster_factory(class_tmp_dir, port_distributor, cargo_build_fixt, request):
    pytest_timeout = get_pytest_timeout(request.config)

    def cluster_factory_():
        # FIXME: instead of os.getcwd() construct a path relative to os.path.realpath(__file__)
        # see how it's done in def binary_path()
        share_dir = os.getcwd() + "/test/plugins/share_dir"
        cluster = Cluster(
            name=request.node.name,
            data_dir=class_tmp_dir,
            share_dir=share_dir,
            base_host=BASE_HOST,
            port_distributor=port_distributor,
            pytest_timeout=pytest_timeout,
        )
        cluster.set_service_password("password")

        _register_cluster_data_dir(request, cluster)

        return cluster

    yield cluster_factory_


@pytest.fixture(scope="class")
def cluster(cluster_factory) -> Generator[Cluster, None, None]:
    """Return a `Cluster` object capable of deploying test clusters."""
    cluster = cluster_factory()
    yield cluster

    # XXX: We use terminate (SIGTERM) instead of kill (SIGKILL), because we rely
    # on the `atexit` callback to dump the coverage information collected during
    # the process's runtime.
    #
    # We use an overriden on_shutdown_timeout to speed up the graceful shutdown
    # (the default is 30 seconds).
    cluster.terminate(on_shutdown_timeout=1)
    log.info(f"Cluster data directory was: {cluster.data_dir}")


@pytest.fixture
def second_cluster(tmpdir, port_distributor, cargo_build_fixt, request):
    cluster2_dir = os.path.join(tmpdir, "cluster2")
    os.makedirs(cluster2_dir, exist_ok=True)

    cluster = Cluster(
        name=request.node.name + "_second_cluster",
        data_dir=cluster2_dir,
        base_host=BASE_HOST,
        port_distributor=port_distributor,
        pytest_timeout=get_pytest_timeout(request.config),
    )

    cluster.set_service_password("password")

    _register_cluster_data_dir(request, cluster)

    yield cluster

    # XXX: We use terminate (SIGTERM) instead of kill (SIGKILL), because we rely
    # on the `atexit` callback to dump the coverage information collected during
    # the process's runtime.
    #
    # We use an overriden on_shutdown_timeout to speed up the graceful shutdown
    # (the default is 30 seconds).
    cluster.terminate(on_shutdown_timeout=1)


@pytest.fixture
def unstarted_instance(
    cluster: Cluster, port_distributor: PortDistributor, pytestconfig
) -> Generator[Instance, None, None]:
    """Returns a deployed instance forming a single-node cluster."""
    cluster.set_service_password("s3cr3t")
    instance = cluster.add_instance(wait_online=False)

    yield instance


@pytest.fixture
def instance(unstarted_instance: Instance):
    unstarted_instance.start()
    unstarted_instance.wait_online()
    yield unstarted_instance


@pytest.fixture
def pg_storage(instance: Instance) -> Generator[PgStorage, None, None]:
    """Returns a PG storage on a single instance."""
    storage = PgStorage(instance)
    yield storage
    storage.close()


@pytest.fixture
def pg_client(pg_storage: PgStorage) -> PgClient:
    """Returns a PG client on a single instance."""
    return pg_storage.new_client()


def pid_alive(pid):
    """Check for the existence of a unix pid."""
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    else:
        return True


def pgrep_tree(pid):
    command = f"exec pgrep -P{pid}"
    try:
        ps = subprocess.check_output(command, shell=True)
        ps = ps.strip().split()
        ps = [int(p) for p in ps]
        subps = map(lambda p: pgrep_tree(p), ps)  # list of lists of pids
        subps = reduce(lambda acc, p: [*acc, *p], subps, [])  # list of pids
        return [pid, *subps]
    except subprocess.SubprocessError:
        return [pid]


# BEWARE! Using `assert log_crawler.matched` in a test might make your test flaky:
#  https://git.picodata.io/core/picodata/-/work_items/3154
class log_crawler:
    def __init__(self, instance: Instance, search_str: str, use_regex: bool = False) -> None:
        self.instance = instance
        self.search_str = search_str
        self.use_regex = use_regex

        # If search_str contains multiple lines, we need to be checking multiple
        # lines at a time. Because self._cb will only be called on 1 line at a
        # time we need to do some hoop jumping to make this work.
        self.matched = False

        if self.use_regex:
            self.regex = re.compile(search_str)
            self.expected_lines = []
            self.n_lines = 1
        else:
            search_bytes = search_str.encode("utf-8")
            self.expected_lines = search_bytes.splitlines()
            self.n_lines = len(self.expected_lines)

        # This is the current window in which we're searching for the search_str.
        # Basically this is just last N lines of output we've seen.
        self.current_window: List[bytes] = []

        self.instance.on_output_line(self._cb)

    def _cb(self, line: bytes):
        # exit early if match was already found
        if self.matched:
            return

        if self.use_regex:
            if self.regex.search(line.decode("utf-8")):
                self.matched = True
            return

        if self.n_lines == 1 and self.expected_lines[0] in line:
            self.matched = True
            return

        if len(self.current_window) == self.n_lines:
            # shift window
            del self.current_window[0]
            self.current_window.append(line.strip(b"\n"))

        elif len(self.current_window) < self.n_lines:
            # extend window
            self.current_window.append(line.strip(b"\n"))
            if len(self.current_window) < self.n_lines:
                # still not engough data, no match possible
                return

        #
        # Look through the search window
        #
        if not self.current_window[0].endswith(self.expected_lines[0]):
            return

        for i in range(1, self.n_lines - 1):
            if self.current_window[i] != self.expected_lines[i]:
                return

        if not self.current_window[-1].startswith(self.expected_lines[-1]):
            return

        self.matched = True

    def wait_matched(self):
        def must_match():
            assert self.matched

        try:
            Retriable().call(func=must_match)
        except Exception as e:
            # Check if a panic happened while we were waiting for a message in logs
            self.instance.check_process_alive()
            raise e from e

    def __repr__(self):
        return f"log_crawler({self.instance}, '{self.search_str}')"


def server(queue: Queue, host: str, port: int) -> None:
    class SimpleHTTPRequestHandler(BaseHTTPRequestHandler):
        QUEUE = queue

        def do_POST(self):
            content_length = int(self.headers["Content-Length"])
            post_data = self.rfile.read(content_length)

            data = json.loads(post_data.decode("utf-8"))
            message = {"message": "Log received successfully", "log": data}
            self.send_response(200)
            self.send_header("Content-type", "application/json")
            self.end_headers()
            response = bytes(json.dumps(message), "utf-8")
            self.wfile.write(response)
            self.QUEUE.put(data)

    httpd = HTTPServer((host, port), SimpleHTTPRequestHandler)
    httpd.serve_forever()


@dataclass
class Postgres:
    cluster: Cluster
    port: int
    host: str = BASE_HOST
    ssl: bool = False
    ssl_verify: bool = False
    cert_file: str | None = None
    key_file: str | None = None
    ca_file: str | None = None

    def install(self):
        # deploy ~~3~~ 1 instances and configure pgproto on the first one
        i1 = self.cluster.add_instance(wait_online=False)
        # See https://git.picodata.io/core/picodata/-/issues/1218
        # TL;DR: this fixes flakiness
        # self.cluster.add_instance(wait_online=False)
        # self.cluster.add_instance(wait_online=False)
        i1.pg_host = self.host
        i1.pg_port = self.port
        i1.pg_ssl = self.ssl
        i1.pg_ssl_cert_file = self.cert_file
        i1.pg_ssl_key_file = self.key_file
        i1.pg_ssl_ca_file = self.ca_file

        if i1.pg_ssl_cert_file is None or i1.pg_ssl_key_file is None or i1.pg_ssl_ca_file is None:
            instance_dir = Path(i1.instance_dir)
            instance_dir.mkdir(exist_ok=True)
            if i1.pg_ssl_cert_file is None:
                shutil.copyfile(SSL_DIR / "server.crt", instance_dir / "server.crt")
            if i1.pg_ssl_key_file is None:
                shutil.copyfile(SSL_DIR / "server.key", instance_dir / "server.key")

            if i1.pg_ssl_ca_file is None and self.ssl_verify:
                shutil.copyfile(SSL_DIR / "combined-ca.crt", instance_dir / "ca.crt")

        self.cluster.wait_online()
        return self

    @property
    def instance(self):
        return self.cluster.instances[0]


# Exists for debugging purposes only. When you're debugging a single test it is
# simpler to configure wireshark (or other tools) for particular port.
# Shouldn't be used when multiple tests are run (will result in address already in use errors)
PG_LISTEN = os.getenv("PG_LISTEN")


@pytest.fixture
def pg_port(port_distributor: PortDistributor):
    if PG_LISTEN is not None:
        return int(PG_LISTEN)

    return port_distributor.get()


@pytest.fixture
def postgres(cluster: Cluster, pg_port: int):
    return Postgres(cluster, port=pg_port).install()


@pytest.fixture
def postgres_with_tls(cluster: Cluster, pg_port: int):
    return Postgres(cluster, port=pg_port, ssl=True).install()


@pytest.fixture
def postgres_with_mtls(cluster: Cluster, pg_port: int):
    return Postgres(cluster, port=pg_port, ssl=True, ssl_verify=True).install()


@pytest.fixture
def postgres_with_custom_cert_paths(cluster: Cluster, pg_port: int):
    cert_file = str(SSL_DIR / "server-with-ext.crt")
    key_file = str(SSL_DIR / "my-server.key")
    ca_file = str(SSL_DIR / "my-combined-ca.crt")
    return Postgres(
        cluster, port=pg_port, ssl=True, ssl_verify=True, cert_file=cert_file, key_file=key_file, ca_file=ca_file
    ).install()


def copy_dir(src: Path, dst: Path):
    def ignore_socks_and_symlinks(directory, names):
        ignored = set()
        for name in names:
            path = Path(directory) / name
            try:
                if path.is_symlink():
                    # E.g. `default_1_1` -> `3308`, a human-readable alias for the
                    # instance data directory. The real directory is copied anyway,
                    # so following the link would only duplicate the data.
                    ignored.add(name)
                elif path.is_socket():
                    # E.g. `admin.sock` of a still running instance.
                    ignored.add(name)
            except OSError:
                pass
        return ignored

    if dst.exists() and any(dst.iterdir()):
        raise ValueError(f"{dst} is not empty, exiting...")

    shutil.copytree(src, dst, dirs_exist_ok=True, ignore=ignore_socks_and_symlinks)


# expects the `mode` to be passed in request.param
# use with @pytest.mark.parametrize("ldap_server", ["plaintext", "tls", "starttls"], indirect=True)
@pytest.fixture
def ldap_server(
    request: pytest.FixtureRequest, cluster: Cluster, port_distributor: PortDistributor
) -> Generator[ldap.LdapServer, None, None]:
    requested_mode = getattr(request, "param", None)
    assert requested_mode is not None, "ldap_server fixture has to be parametrized with a tls mode"

    yield from ldap.ldap_server_fixture_impl(cluster.data_dir, port_distributor.get(), mode=requested_mode)


@pytest.fixture
def ldap_server_plaintext(
    cluster: Cluster, port_distributor: PortDistributor
) -> Generator[ldap.LdapServer, None, None]:
    yield from ldap.ldap_server_fixture_impl(cluster.data_dir, port_distributor.get(), mode="plaintext")


@pytest.fixture
def ldap_server_tls(cluster: Cluster, port_distributor: PortDistributor) -> Generator[ldap.LdapServer, None, None]:
    yield from ldap.ldap_server_fixture_impl(cluster.data_dir, port_distributor.get(), mode="tls")


@pytest.fixture
def ldap_server_starttls(cluster: Cluster, port_distributor: PortDistributor) -> Generator[ldap.LdapServer, None, None]:
    yield from ldap.ldap_server_fixture_impl(cluster.data_dir, port_distributor.get(), mode="starttls")


GITLAB_URL = "https://git.picodata.io/"
PICODATA_GITLAB_PROJECT_ID = 58

# Flaky test retries collected during the current test session.
_flaky_test_retries: set[str] = set()

# Test group nodeids together with the attempt numbers for which the cluster data
# directories were already copied to CI artifacts (see `_copy_cluster_artifacts`).
# The attempt is `None` for tests which are not rerun.
_saved_attempts: set[tuple[str, int | None]] = set()

# Cluster data directories by test group nodeid and attempt number.
_cluster_data_dirs: dict[tuple[str, int | None], set[Path]] = {}


def _test_group_nodeid(node: pytest.Item | pytest.Class) -> str:
    """
    Nodeid of the test group the node belongs to.

    A test group is a test class with all tests collected in it, or a single standalone
    (module-level) test. The group nodeid is the nodeid of the enclosing test class if
    there is one (this covers both test items inside the class and the class itself,
    which is the request node of a class-scoped fixture), or the node's own nodeid
    otherwise (standalone tests and the request nodes of their function-scoped
    fixtures).

    Failure tracking (`_saved_attempts`) and cluster data directory registration
    (`_cluster_data_dirs`) are both keyed by group nodeid. This way a cluster
    registered from a fixture of any scope lands in the same group as the tests using
    it, so its data directory is uploaded to CI artifacts if any of those tests fails.
    """
    cls = node.getparent(pytest.Class)
    if cls is not None:
        return cls.nodeid
    return node.nodeid


def _test_attempt(node: pytest.Item | pytest.Class) -> int | None:
    attempt = getattr(node, "execution_count", None)
    # Keep the original artifact key on the first attempt, including for
    # class-scoped clusters whose fixture node has no execution_count.
    if attempt == 1 and node.get_closest_marker("flaky") is _BOOTSTRAP_RETRY.mark:
        return None
    return attempt


def _register_cluster_data_dir(request: pytest.FixtureRequest, cluster: Cluster):
    key = (_test_group_nodeid(request.node), _test_attempt(request.node))
    _cluster_data_dirs.setdefault(key, set()).add(Path(cluster.data_dir))


def _artifact_dir_name(group: str, attempt: int | None, data_dir_name: str | None = None) -> str:
    """
    All artifact directories reside directly in
    `test-artifacts/` and are named `<test file>-<test name>`, with an
    `-attempt-<N>` suffix added for tests which are rerun (i.e. marked as flaky).
    """
    attempt_part = "" if attempt is None else f"-attempt-{attempt}"
    name = group.rsplit("/", 1)[-1].replace("::", "-") + attempt_part
    if data_dir_name is not None:
        name += f"-{data_dir_name}"

    return name


def _copy_cluster_artifacts(group: str, attempt: int | None):
    # Cluster artifacts are saved only when the UPLOAD_TEST_ARTIFACTS variable is "true".
    if os.getenv("UPLOAD_TEST_ARTIFACTS") != "true":
        return

    data_dirs = sorted(_cluster_data_dirs.get((group, attempt), ()))
    if not data_dirs:
        return

    _saved_attempts.add((group, attempt))

    artifacts_root = project_root_path() / "test-artifacts"

    suffixed = len(data_dirs) > 1
    for data_dir in data_dirs:
        dst = artifacts_root / _artifact_dir_name(group, attempt, data_dir.name if suffixed else None)
        if dst.exists():
            log.warning(f"cluster artifacts destination {dst} already exists, skipping")
            continue
        try:
            log.info(f"saving cluster data directory {data_dir} to {dst}")
            copy_dir(data_dir, dst)
        except Exception:
            shutil.rmtree(dst, ignore_errors=True)
            log.exception(f"failed to save cluster data directory {data_dir} to {dst}")


def _report_flaky_test_retries_to_gitlab(node_ids: set[str]):
    gitlab_token = os.getenv("PYTEST_REPORT_GITLAB_TOKEN")
    if not (os.getenv("CI") and gitlab_token):
        reason = "not a CI run" if not os.getenv("CI") else "PYTEST_REPORT_GITLAB_TOKEN is not set"
        log.info(f"Skipping flaky test report to GitLab: {reason}")
        return

    import gitlab

    gl = gitlab.Gitlab(url=GITLAB_URL, private_token=gitlab_token)
    project = gl.projects.get(id=PICODATA_GITLAB_PROJECT_ID, lazy=True)

    job_url = os.getenv("CI_JOB_URL")
    assert job_url

    for node_id in sorted(node_ids):
        try:
            _report_flaky_test_retry_to_gitlab(project, node_id, job_url)
        except Exception:
            log.exception(f"Failed to report flaky test {node_id} to GitLab")


def _report_flaky_test_retry_to_gitlab(project, node_id: str, job_url: str):
    issue_title = f"flaky: {node_id}"
    search_issues = project.issues.list(search=issue_title)

    issue = None
    for search_issue in search_issues:
        if search_issue.title == issue_title:
            issue = search_issue
            break

    if issue is None:
        raise Exception(
            f"Cant find ticket to report flaky test result. Test name: {node_id}, search result: {search_issues}"
        )

    if issue.state == "closed":
        issue.state_event = "reopen"
        issue.save()

    issue.discussions.create(
        {
            "body": f"[AUTOMATIC COMMENT] The test failed once again. \
        See logs and cluster files in job artifacts: {job_url}"
        }
    )


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_makereport(item: pytest.Item, call: pytest.CallInfo):
    attempt = _test_attempt(item)
    # Only explicitly marked tests have individual flaky-test tickets.
    marker = item.get_closest_marker("flaky")
    if attempt is not None and attempt > 1 and marker is not None and marker is not _BOOTSTRAP_RETRY.mark:
        _flaky_test_retries.add(item.nodeid)

    outcome = yield
    report: pytest.TestReport = outcome.get_result()
    if report.failed or report.outcome == "rerun":
        group = _test_group_nodeid(item)
        if (group, attempt) not in _saved_attempts:
            _copy_cluster_artifacts(group, attempt)


def pytest_sessionfinish(session: pytest.Session, exitstatus: pytest.ExitCode):
    if _flaky_test_retries:
        try:
            _report_flaky_test_retries_to_gitlab(_flaky_test_retries)
        except Exception:
            log.exception("Failed to report flaky test retries to GitLab")


@pytest.fixture(scope="session")
def registry():
    return get_or_make_registry()


def make_config(storage_replication_factor: int) -> str:
    """Returns config file contents in yaml format for a cluster with an arbiter
    tier and a storage tier with a given replication factor.
    """
    return f"""
cluster:
    name: test
    tier:
        arbiter:
            replication_factor: 1
            can_vote: true
            bucket_count: 0
        storage:
            replication_factor: {storage_replication_factor}
            can_vote: false
    """
