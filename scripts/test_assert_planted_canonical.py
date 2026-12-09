#!/usr/bin/env python3
"""Unit checks for assert_planted_bundle._canonical_endpoint userinfo stripping."""

import sys

from assert_planted_bundle import _canonical_endpoint


def main():
    cases = [
        ("http://user:pass@127.0.0.1:54407/db", "127.0.0.1:54407"),
        ("http://user:pass@[::1]:54407/status", "[::1]:54407"),
        ("http://127.0.0.1:54407/", "127.0.0.1:54407"),
        ("http://[::1]:54407/", "[::1]:54407"),
        ("127.0.0.1:54407", "127.0.0.1:54407"),
        ("http://user@localhost:4001/x", "127.0.0.1:4001"),
    ]
    failed = 0
    for raw, want in cases:
        got = _canonical_endpoint(raw)
        if got != want:
            print("FAIL %r -> %r want %r" % (raw, got, want), file=sys.stderr)
            failed += 1
        else:
            print("ok %r -> %r" % (raw, got))
    if failed:
        return 1
    print("canonical endpoint userinfo checks passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
