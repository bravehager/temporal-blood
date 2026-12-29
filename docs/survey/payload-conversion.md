# Survey: payload conversion

How Temporal's SDKs let a program change how its values are written: payload
converters, payload codecs, failure converters and serialization context.
[SUPPORT.md](../SUPPORT.md#arguments-and-payloads) lists what this SDK has. The encodings
every SDK shares are in `pkg/temporal/encodings.blood`.

Read from source at the releases below on 2026-12-29.

| Source | Release | Links below are relative to |
|---|---|---|
| Rust SDK | v1.4.0 | `https://github.com/temporalio/sdk-rust/blob/v1.4.0/crates/` |
| Go SDK | v1.53.0 | `https://github.com/temporalio/sdk-go/blob/v1.53.0/` |
| Java SDK | v1.42.0 | `https://github.com/temporalio/sdk-java/blob/v1.42.0/temporal-sdk/src/main/java/io/temporal/` |
| TypeScript SDK | v1.28.0 | `https://github.com/temporalio/sdk-typescript/blob/v1.28.0/packages/` |
| Python SDK | 1.38.0 | `https://github.com/temporalio/sdk-python/blob/1.38.0/temporalio/` |
| .NET SDK | 1.23.0 | `https://github.com/temporalio/sdk-dotnet/blob/1.23.0/src/Temporalio/` |
| Ruby SDK | v1.9.0 | `https://github.com/temporalio/sdk-ruby/blob/v1.9.0/temporalio/lib/temporalio/` |
| Features | 57e79c6 | `https://github.com/temporalio/features/tree/57e79c636e13a487ffec8adf9207e4e51f5594b0/features/` |
| Documentation | c620183 | `https://github.com/temporalio/documentation/blob/c620183f3354f93e0d6d8746b61fcd0cdbf69a94/docs/encyclopedia/data-conversion/` |

## The three parts

| Part | Turns | Into | Runs in workflow code |
|---|---|---|---|
| Payload converter | a value | a payload | yes, so it must be deterministic |
| Failure converter | an error | a `Failure` message | yes |
| Payload codec | payloads | other payloads | no, except in Go and Java |

A value goes through the converter and then the codec, and comes back the
other way. Every SDK groups the three in one data converter, given to the
client. A worker takes it from its client.

## Side by side

**Rust** (`common-wasm/src/data_converters.rs#L31`, `#L251`, `#L386`)

```rust
let converter = DataConverter::new(
    PayloadConverter::default(),
    DefaultFailureConverter::new(true), // encode common attributes
    Encryption::new(key),
);
ClientOptions::new("default").data_converter(converter).build()

impl PayloadCodec for Encryption {
    fn encode(&self, ctx: &SerializationContextData, payloads: Vec<Payload>)
        -> BoxFuture<'static, Result<Vec<Payload>, PayloadConversionError>>;
    // and decode
}
```

A type can also convert itself, by implementing `TemporalSerializable` and
`TemporalDeserializable`. The default converter asks the type first, then uses
serde. `WrongEncoding` means "try the next", and any other error stops.

**Go** (`converter/codec.go#L38`, `#L183`)

```go
client.Dial(client.Options{
    DataConverter: converter.NewCodecDataConverter(
        converter.GetDefaultDataConverter(), encryption, converter.NewZlibCodec(options)),
    FailureConverter: temporal.NewDefaultFailureConverter(
        temporal.DefaultFailureConverterOptions{EncodeCommonAttributes: true}),
})
```

A custom converter is a `PayloadConverter` in `NewCompositeDataConverter(...)`.

**Java** (`common/converter/CodecDataConverter.java`, `payload/codec/PayloadCodec.java`)

```java
DataConverter base = DefaultDataConverter.newDefaultInstance()
    .withPayloadConverterOverrides(new MyConverter());
new CodecDataConverter(base, List.of(encryption), /* encodeFailureAttributes */ true);
```

**TypeScript** (`common/src/converter/data-converter.ts`)

```ts
const dataConverter = {
  payloadConverterPath: require.resolve('./my-converter'),
  failureConverterPath: require.resolve('./my-failures'),
  payloadCodecs: [compression, encryption],
};
```

The converters are paths because workflow code runs in its own bundle. The
codecs are objects, because they never run there.

**Python** (`converter/_data_converter.py#L68`, `converter/_payload_codec.py#L12`)

```python
DataConverter(
    payload_converter_class=MyConverter,
    payload_codec=Encryption(),
    failure_converter_class=DefaultFailureConverterWithEncodedAttributes,
)
```

**.NET** (`Converters/DataConverter.cs`, `Converters/IPayloadCodec.cs`)

```csharp
DataConverter.Default with {
    PayloadCodec = new Encryption(),
    FailureConverter = new DefaultFailureConverter(new() { EncodeCommonAttributes = true }),
}
```

**Ruby** (`converters/data_converter.rb`, `converters/failure_converter.rb#L26`)

```ruby
Temporalio::Converters::DataConverter.new(
  payload_codec: Encryption.new,
  failure_converter: Temporalio::Converters::FailureConverter.new(encode_common_attributes: true)
)
```

### Where they differ

| | Rust, Python, .NET, Ruby | TypeScript | Go, Java |
|---|---|---|---|
| Codecs | one | a list, encoded first to last | a list, encoded last to first |
| Runs | on whole tasks and answers, outside workflow code | the same | inside the data converter, so also when workflow code converts a value |
| Codec may return | Python, .NET and Ruby: fewer payloads than it got, but at least one. Rust doesn't say | doesn't say | doesn't say |

Go needs `DataConverterWithoutDeadlockDetection` for a slow codec, since a
workflow waits for it (`internal/workflow_deadlock.go#L50`).

## What a codec touches

A codec sees every payload: arguments, results, signal, query and update
values, heartbeat and failure details, memo values, summaries and other user
metadata, and the details of markers that the SDK's language layer makes.

| | Encoded | Source |
|---|---|---|
| Search attributes | never: the server indexes them | Rust `common/src/payload_visitor.rs#L57`, Go `converter/grpc_interceptor.go#L39`, Python `bridge/worker.py#L319`, Ruby `internal/worker/workflow_worker.rb` |
| Headers | see below | |
| Failure message and stack trace | only if moved to encoded attributes | below |
| Workflow, activity, signal and query names, IDs, task queues | never: they aren't payloads | |

**Headers** are where the SDKs disagree:

| SDK | Headers |
|---|---|
| Rust | encoded: its visitor doesn't skip them, and its tests expect it (`common/src/payload_visitor.rs#L484`, `#L541`) |
| .NET, Ruby | encoded in workflow tasks (`Worker/WorkflowCodecHelper.cs`, `internal/worker/workflow_worker.rb`) |
| Python | `header_codec_behavior`: off by default (`common.py#L1616`) |
| TypeScript | `codecHeaders`: off by default, experimental (`worker/src/worker-options.ts#L207`) |
| Go, Java | each context propagator chooses, off by default (`internal/headers.go#L48`, `common/context/ContextPropagator.java#L109`) |

A worker that meets an encoded header it didn't expect passes on a payload it
can't read. A codec that returns payloads it didn't encode unchanged reads
both kinds.

## Failures

The message and stack trace of a failure are plain text, even with a codec. An
option moves them into a payload, which the codec then encodes. Rust does so
from the innermost cause outward
(`common-wasm/src/data_converters/failure_converter.rs#L807`):

```text
message:            "Encoded failure"
stack_trace:        ""
encoded_attributes: {"message": "card 42 declined", "stack_trace": "..."}
```

Every SDK uses those same words and that same JSON, and it is off by default in
all. Reading doesn't depend on the option: a failure that has
`encoded_attributes` is restored. In Rust one that can't be read keeps
"Encoded failure" as its message. The feature `data_converter/failure` checks
the failure and its cause.

A failure's type stays plain, since retry policies compare it. Its details
always go through the codec.

## When a codec fails

| | Rust | Source |
|---|---|---|
| Decoding a workflow task | fails the task, "Failed decoding activation: ..." | `sdk/src/lib.rs#L1519` |
| Encoding its answer | fails the task, "Failed encoding completion: ..." | `sdk/src/lib.rs#L1098` |
| Decoding an activity task | fails the attempt, which can be retried | `sdk/src/lib.rs#L1632` |
| Encoding its result | the same | `sdk/src/lib.rs#L1159` |
| In a client | the call fails | |

The task's cause is `WorkflowWorkerUnhandledFailure`. Rust tests that each of
the first four recovers after one failure
(`sdk-core/tests/integ_tests/data_converter_tests.rs`,
`codec_errors_fail_tasks_and_retry`). Python, TypeScript and .NET also fail the
workflow task (`worker/_workflow.py#L493`, `#L542`;
`worker/src/worker.ts#L1675`; `Worker/WorkflowWorker.cs#L410`, `#L440`). So a
missing key stops a workflow until a worker has it, and loses nothing. Go is
different: there an error from a codec may fail the workflow itself, and a panic
fails the task (`converter/codec.go#L24-L38`).

## Determinism

A codec may use random numbers, the clock and the network. Encryption needs a
new nonce each time, so encoding one value twice gives different bytes. Replay
doesn't notice, for two reasons:

- workflow code only sees decoded payloads, and the codec runs before and
  after it;
- replay compares a command with its event by kind, ID and type, and not by
  payload.

A converter is different. It runs while the workflow does, so it must give the
same value each time it reads the same payload.

## Serialization context

The context says what a payload belongs to, so that a codec can choose a key
by namespace, or authenticate the workflow's ID along with the data. It is
experimental in the SDKs that have it.

| SDK | Workflow | Activity | How it is passed |
|---|---|---|---|
| Rust | empty | empty | an argument of every call (`common-wasm/src/data_converters.rs#L219`) |
| TypeScript | namespace, workflow ID | and activity ID, whether local | an optional argument |
| Python | namespace, workflow ID | and activity ID, type and queue, workflow type, whether local | `with_context` returns a copy (`converter/_serialization_context.py#L155`) |
| Java | namespace, workflow ID | and workflow type, activity type and queue | `withContext` returns a copy |
| .NET | namespace, workflow ID | the same as Python, with type and queue marked unreliable | `WithSerializationContext` returns a copy (`Converters/ISerializationContext.cs`) |
| Go | has a workflow ID; other fields not checked | not checked | `WithSerializationContext` returns a copy (`converter/serialization_context.go`) |
| Ruby | none found | none found | |

- The context is of the payload's owner. A child's input has the child's
  workflow ID, and a signal to another workflow has the target's.
- Both sides must build the same context. The features under
  `serialization_context/` stamp it on each payload and refuse another.
- Some paths have none, so a codec must also work without.
- Replaying a downloaded history may use another namespace and workflow ID. A
  codec that depends on them then can't decode. The features turn off their
  replay check in Go and Java for this reason
  (`serialization_context/README.md`).

## The codec server

The web UI and the `temporal` command have no keys, so they show encoded
payloads. A codec server is an HTTP server that the user runs, with the same
codec as the workers. It has two endpoints, `POST /encode` and `POST /decode`,
and both take and return `{"payloads": [...]}` in protobuf's JSON form. The UI
and the command call it. Temporal's server never does (`codec-server.mdx`).

Go has a handler for it and a codec that calls one
(`converter/codec.go#L454`, `#L471`). It needs HTTPS, access checks and, for a
browser, CORS headers.

## Keys

- Each payload names its key. Temporal's
  [Python](https://github.com/temporalio/samples-python/blob/54c984d4dc8456d29ced8c65304a61e0e4e6b41d/encryption/codec.py)
  and [Go](https://github.com/temporalio/samples-go/blob/3e0f13620ad1cf43a7b7ff0766363c672420423c/encryption/data_converter.go)
  samples use the metadata `encoding: binary/encrypted` and
  `encryption-key-id`. The whole payload, with its own metadata, is what is
  encrypted. In Python the data is a 12-byte nonce and then AES-GCM's output,
  with no associated data.
- To rotate, encrypt with the new key and keep the old ones for reading, for
  as long as a history that used them is kept. Workers and clients need the
  new key before anything encrypts with it.
- The documentation asks for a new AES-GCM key before about 2^32 uses of one
  (`key-management.mdx`).
- An unknown key is an error, never a payload passed on as it is. A payload
  that isn't encrypted is passed on, so that encryption can be turned on while
  workflows run.
