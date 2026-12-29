This is a Blood package (`package.blood` + `.blood` files).
Run `blood guide` for syntax/laws, `blood guide std` for typed stdlib signatures, and `blood guide list` for all topics.

After edits, run these (both auto-sync disk):

```sh
blood check
blood test --skip-tag live --skip-tag slow
```

Don't run `blood test` without the skips. While a Temporal server is running on port 7233, it also runs the `record` tests, which overwrite the fixtures in `pkg/testing/fixtures`. For the same reason, add `--skip-tag record` when you run the `live` or `docker` tests. [Tags](docs/TESTING.md#tags) lists what each tag needs.
