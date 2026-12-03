#!/usr/bin/env python3
"""Run a deterministic shard of a Go package's tests."""

from __future__ import annotations

import argparse
import re
import subprocess
import sys


def list_tests(pkg: str, skip_pattern: str) -> list[str]:
    out = subprocess.check_output(["go", "test", "-list", ".", pkg], text=True)
    skip_re = re.compile(skip_pattern) if skip_pattern else None
    tests = []
    for raw in out.splitlines():
        name = raw.strip()
        if not name or not (name.startswith("Test") or name.startswith("Example")):
            continue
        if skip_re and skip_re.search(name):
            continue
        tests.append(name)
    tests.sort()
    return tests


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--shard", type=int, required=True)
    parser.add_argument("--total", type=int, required=True)
    parser.add_argument("--skip", default="")
    parser.add_argument("pkg")
    parser.add_argument("go_test_args", nargs=argparse.REMAINDER)
    args = parser.parse_args()

    if args.total <= 0 or not (0 <= args.shard < args.total):
        parser.error(f"invalid shard {args.shard}/{args.total}")

    extra = args.go_test_args
    if extra and extra[0] == "--":
        extra = extra[1:]

    all_tests = list_tests(args.pkg, args.skip)
    selected = [name for idx, name in enumerate(all_tests) if idx % args.total == args.shard]
    if not selected:
        print(f"shard {args.shard}/{args.total}: 0 tests selected from {args.pkg}", file=sys.stderr)
        return 0

    run_regex = "^(" + "|".join(re.escape(name) for name in selected) + ")$"
    cmd = ["go", "test", *extra, "-run", run_regex]
    if args.skip:
        cmd.extend(["-skip", args.skip])
    cmd.append(args.pkg)
    print(
        f"shard {args.shard + 1}/{args.total}: running {len(selected)}/{len(all_tests)} tests in {args.pkg}",
        file=sys.stderr,
        flush=True,
    )
    return subprocess.call(cmd)


if __name__ == "__main__":
    raise SystemExit(main())
