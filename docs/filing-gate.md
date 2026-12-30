# Upstream filing gate

Do not draft an upstream issue, and do not add a new [`docs/trophy-case.md`](trophy-case.md) row, until all nine checks below pass. Private security disclosures are the only carve-out for check 9.

1. **Controls pass.** `fuss -self-check` passes, and the target run records real acknowledged writes.
2. **Replay rate is real.** Replay the saved bundle with `-replay-bundle -repeat 10` and record the actual `X/10` rate against `(verdict, reason, label)`. Tier 1 is `10/10`. Tier 2 is `5/10` to `9/10` with every miss a clean `PASS` and 0 `REPLAY DIVERGED` trials, labeled timing-sensitive. Never file under `5/10` or after any `REPLAY DIVERGED` outcome.
3. **Schedule is shrunk.** Reduce the failing schedule with `fuss shrink`, or note explicitly that the schedule is already a single-action minimum.
4. **Fuss is not the bug.** Use `fuss explain` and the target logs to rule out Fuss, `crashfs`, proxy, and scenario quirks.
5. **The target promised the invariant.** Quote the docs or flag that states the promise.
6. **Latest release or `main`.** Reproduce on the latest release or `main`, changing settings only through documented flags.
7. **Not a duplicate.** Check upstream issues and Jepsen/Hydo reports for the same bug.
8. **Issue body is complete.** Include the target version, exact command, seed, replay rate, YAML, and `fuss explain` or bundle proof.
9. **Harness is public.** Push the harness under `examples/{target}/` and put a live permalink in the issue body. Private security disclosures may omit the public harness.
