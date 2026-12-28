# hello_activity_retry

| File | What |
|---|---|
| [`hello_activity_retry.blood`](hello_activity_retry.blood) | The port: the activity, its failures, the retry policy, and the workflow |
| [`hello_activity_retry_tests.blood`](hello_activity_retry_tests.blood) | The Java sample's tests, one for one, and one more |
| [`java/`](java/) | The original Java sample and its test, unmodified (Apache-2.0; [`java/LICENSE`](java/LICENSE)) |

Ported from Java's
[HelloActivityRetry](https://github.com/temporalio/samples-java/blob/016353cc6031f57a1c227013b0961f2d8ec45fbe/core/src/main/java/io/temporal/samples/hello/HelloActivityRetry.java):
an activity fails three times and succeeds on its fourth attempt, retried
under the workflow's retry policy.

| | Java | Blood |
|---|---|---|
| Activity | `@ActivityInterface GreetingActivities { String composeGreeting(String greeting, String name); }` | `@derive(temporal.ActivityDefinitions) service GreetingActivities { fn compose_greeting(greeting: str, name: str) -> str fails { ComposeError }; }` |
| Failures | `throw new IllegalStateException("not yet")`; the failure's type is the exception class | `fail ComposeError.IllegalState { message: "not yet" }`; the failure's type is the variant, `IllegalState` |
| Implementation state | `callCount` and `lastInvocationTime` fields on `GreetingActivitiesImpl` | `let calls: std.sync.Mutex<Calls>` in the `GreetingActivities.Live` layer |
| Clock and output | `System.currentTimeMillis()`, `System.out.print` | `needs { std.sys.Clock, std.sys.Stdio }` on the layer; workflow code can't ask for either |
| Retry policy | `RetryOptions` with `setInitialInterval(1s)`, `setDoNotRetry(IllegalArgumentException)` | `temporal.RetryPolicy { initial_interval: 1s, non_retryable_error_types: ["IllegalArgument"] }` |
| Calling the activity | `activities.composeGreeting("Hello", name)` on a stub made with the options | `GreetingActivities.execute_compose_greeting("Hello", name, greeting_options())?` |

The tests:

| Java test | What it checks | Blood test |
|---|---|---|
| `testActivityImpl` | The real implementation succeeds after its retries, in the test environment with time skipping | "the activity succeeds on its fourth attempt", with `temporal.testing.execute_locally`; it also gives the activity a test clock and captured stdout, and checks what it printed |
| `testMockedActivity` | A Mockito mock throws three times then returns; `verify(..., times(4))` | "a mocked activity is retried until it returns": a `Scripted` layer counts calls in a `Mutex` the test reads |
| (none) | The `setDoNotRetry` policy the sample sets is never exercised | "a failure type the retry policy lists isn't retried": one attempt, and the workflow fails with `IllegalArgument` |

The failure type names differ from Java's (`java.lang.IllegalArgumentException`
there), so a Java worker and this one would need the same names to
interoperate.
