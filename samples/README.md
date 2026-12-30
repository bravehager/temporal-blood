# Samples

Official Temporal samples ported to Blood, and one of our own. Each ported sample is a folder holding
the port, its tests (the original's tests ported one for one), and the
original source, unmodified and under its own license, so the two can be
read side by side:

```
samples/<name>/
  <name>.blood          the port
  <name>_tests.blood    the original's tests, ported
  README.md             what maps to what, and what isn't ported
  go/, java/, ...       the original sample, unmodified, with its LICENSE
```

Recorded histories that an original ships (such as Go's `helloworld.json`)
stay with it, so a replay test can read them once we can decode Temporal's
JSON history format.

Run the tests with `blood test samples`. Tests tagged `live` need
`temporal server start-dev` on 127.0.0.1:7233 and skip without it.

| Sample | Ported from | Status |
|---|---|---|
| [encryption](encryption/) | Python [encryption](https://github.com/temporalio/samples-python/tree/54c984d4dc8456d29ced8c65304a61e0e4e6b41d/encryption) | Ported without the codec server. It has no tests, so they are ours |
| [hello_activity_retry](hello_activity_retry/) | Java [HelloActivityRetry](https://github.com/temporalio/samples-java/blob/016353cc6031f57a1c227013b0961f2d8ec45fbe/core/src/main/java/io/temporal/samples/hello/HelloActivityRetry.java) | Both tests ported, and one for the non-retryable failure type the sample sets but never tests |
| [hello_continue_as_new](hello_continue_as_new/) | Python [hello_continue_as_new](https://github.com/temporalio/samples-python/blob/54c984d4dc8456d29ced8c65304a61e0e4e6b41d/hello/hello_continue_as_new.py) | Ported without its log line. It has no tests, so they are ours |
| [hello_local_activity](hello_local_activity/) | Python [hello_local_activity](https://github.com/temporalio/samples-python/blob/54c984d4dc8456d29ced8c65304a61e0e4e6b41d/hello/hello_local_activity.py) | Ported. It has no tests, so they are ours |
| [hello_world](hello_world/) | Go [helloworld](https://github.com/temporalio/samples-go/tree/dac9d7d5dd82683f60c2f8870d057ad25713f786/helloworld) | 3 of 4 tests ported; the replay test needs a JSON history decoder |
| [trace_id](trace_id/) | Ours | A trace ID that goes from a client through a workflow into its activities and child, by interceptors |
