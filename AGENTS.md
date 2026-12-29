This is a Blood package (`package.blood` + `.blood` files).
Run `blood guide` for syntax/laws, `blood guide std` for typed stdlib signatures, and `blood guide list` for all topics.

After edits, run these (all auto-sync disk), with the tests that cover what you changed:

```sh
blood check
blood lint
blood test tests -k "..."   # or pkg, or samples
```

[CI](docs/TESTING.md#ci) runs everything else on each push to main, so don't run whole suites here. To run the everyday tests anyway:

```sh
blood test --skip-tag live --skip-tag slow
```

Don't run `blood test` without the skips. While a Temporal server is running on port 7233, it also runs the `record` tests, which overwrite the fixtures in `tests/fixtures`. For the same reason, add `--skip-tag record` when you run the `live` or `docker` tests. [Tags](docs/TESTING.md#tags) lists what each tag needs.
