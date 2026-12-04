#!/usr/bin/env python3

import argparse
import subprocess
import pathlib
import os
import time

import logging

logging.basicConfig(format="%(asctime)s %(levelname)s %(message)s", level=logging.INFO)

GET_SOURCES_ATTEMPTS = int(os.environ.get("GET_SOURCES_ATTEMPTS", 3))
PROJECT_DIR = pathlib.Path(__file__).parent.parent

DEFAULT_FETCH_DIRS = ["tarantool-sys", "tarantool-sys/third_party/luajit"]

DEEPEN_LIMIT = 1000


def get_fetch_dirs():
    fetch_dirs = os.environ.get("GIT_FETCH_TAGS_DIRS")
    if fetch_dirs is not None:
        return fetch_dirs.split(",")

    return DEFAULT_FETCH_DIRS


def run(cmd: str, cwd_in_project_dir: pathlib.Path):
    logging.info(f"Running: '{cmd}' in '{cwd_in_project_dir}'")
    completed = subprocess.run(cmd, shell=True, executable="/bin/bash", text=True, cwd=PROJECT_DIR / cwd_in_project_dir)
    logging.info(f"Exitcode: {completed.returncode}")
    return completed


def clear_stale_git_locks(path: pathlib.Path):
    # A job killed mid-fetch leaves a `shallow.lock` in the repository's git
    # dir, and a failed automatic gc leaves `gc.log`. Git refuses to fetch
    # while `shallow.lock` exists and skips gc while `gc.log` exists.
    # Each concurrent job gets its own build directory and in-job git
    # commands run sequentially, so both files always belong to a finished
    # or killed process. Remove them before every deepen attempt.
    completed = subprocess.run(
        ["git", "rev-parse", "--absolute-git-dir"],
        cwd=PROJECT_DIR / path,
        capture_output=True,
        text=True,
    )
    if completed.returncode != 0:
        logging.warning(f"Can't find the git dir of '{path}': {completed.stderr.strip()}")
        return

    git_dir = pathlib.Path(completed.stdout.strip())
    for name in ("shallow.lock", "gc.log"):
        candidate = git_dir / name
        if candidate.is_file():
            logging.warning(f"Removing stale '{candidate}'")
            candidate.unlink()


def head_commit_count(path: pathlib.Path):
    completed = subprocess.run(
        ["git", "rev-list", "--count", "HEAD"],
        cwd=PROJECT_DIR / path,
        capture_output=True,
        text=True,
    )
    if completed.returncode != 0:
        return None
    return int(completed.stdout.strip())


def deepen(path: pathlib.Path):
    # GitLab leaves the submodule HEAD detached at the pinned commit, which
    # the shallow fetch does not attach to any ref. A bare `git fetch
    # --deepen` only deepens the history of existing refs, so for such a
    # detached pin it is a no-op: the command exits 0 without fetching
    # anything and the describe loop below would spin until DEEPEN_LIMIT.
    # Fetching the commit explicitly deepens exactly its ancestry, and
    # `--tags` brings the tags that a raw-sha fetch would never auto-follow.
    completed = subprocess.run(
        ["git", "rev-parse", "HEAD"],
        cwd=PROJECT_DIR / path,
        capture_output=True,
        text=True,
    )
    if completed.returncode != 0:
        raise Exception(f"cant resolve HEAD on {path}: {completed.stderr.strip()}")
    head = completed.stdout.strip()

    for i in range(GET_SOURCES_ATTEMPTS):
        clear_stale_git_locks(path)
        # Auto gc is disabled on the fetch: it would otherwise spawn a
        # detached `gc --auto` racing the next round, and when gc cannot
        # detach, its failure fails the fetch, burning a retry for nothing.
        # The repository is packed once, after the describe loop succeeds.
        completed = run(f"git -c gc.auto=0 fetch origin {head} --deepen 50 --tags", path)
        if completed.returncode == 0:
            return

        logging.info(f"Sleeping for {2**i}s")
        time.sleep(2**i)

    raise Exception(f"out of attempts for git fetch on {path}")


def ensure_describe(path: pathlib.Path):
    last_count = None
    for _ in range(DEEPEN_LIMIT):
        completed = run("git describe", path)
        if completed.returncode == 0:
            # Best-effort `gc --auto`: nothing else runs gc on the persistent
            # runner workspace, and each deepen fetch leaves objects behind.
            # Not detached, so that a slow pack finishes inside this job; a
            # failure here is not fatal, the next job just removes the
            # gc.log again.
            run("git -c gc.autoDetach=false gc --auto", path)
            return

        count = head_commit_count(path)
        if last_count is not None and count == last_count:
            raise Exception(f"deepening '{path}' fetches nothing (stuck at {count} commits)")
        last_count = count

        logging.info("Describe failed, fetching more")

        deepen(path)

    raise Exception(f"cant fetch tag on {path}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        prog="GetGitTags", description="Fetch enough commits for specified paths for git describe to return proper tag"
    )
    parser.add_argument("dirs", nargs="*", default=get_fetch_dirs(), type=str)
    args = parser.parse_args()

    for path in args.dirs:
        t0 = time.time()
        ensure_describe(path)
        logging.info(f"Completed tag fetching for '{path}'. Took: {time.time() - t0:.2f}s")
