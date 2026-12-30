# encryption

The server never sees what a workflow is given or gives: every value is
encrypted before it leaves the worker or the client.

| File | What |
|---|---|
| [`codec.blood`](codec.blood) | The encryption: a `temporal.PayloadCodec`, and where its keys come from |
| [`encryption.blood`](encryption.blood) | The workflow, which knows nothing of it |
| [`worker.blood`](worker.blood), [`starter.blood`](starter.blood) | The programs |
| [`encryption_tests.blood`](encryption_tests.blood) | Our tests; the Python sample has none. One reads the raw history on a Temporal server |
| [`python/`](python/) | The original Python sample, unmodified (MIT; [`python/LICENSE`](python/LICENSE)) |

Ported from Python's
[encryption](https://github.com/temporalio/samples-python/tree/54c984d4dc8456d29ced8c65304a61e0e4e6b41d/encryption).
The names, the format and the key are the same, so this worker runs what the
Python starter starts, and the other way round.

| | Python | Blood |
|---|---|---|
| The codec | `class EncryptionCodec(PayloadCodec)` | `layer temporal.PayloadCodec.Encryption` |
| Its use | `data_converter=dataclasses.replace(.., payload_codec=EncryptionCodec())` | `provide { temporal.Client.Live(options), Encrypted }` |
| Its key | an argument with a default | a service, `Keys` |
| Changing keys | an unknown key is an error | the same, and `Keys.find` can know several |
| A failure's message | readable | encrypted |
| Headers | readable | encrypted |

With a server on port 7233, such as `temporal server start-dev`:

```sh
blood run temporal.samples.encryption.worker.main
blood run temporal.samples.encryption.starter.main   # in another terminal
temporal workflow show --workflow-id encryption-workflow-id
```

The last shows that the values can't be read. The key is in the source, so use
your own for anything real.

Not ported: `codec_server.py`, which decrypts for the web UI and the `temporal`
command. The Python one can read what this sample wrote.
[DEFINITIONS.md](../../docs/DEFINITIONS.md#payload-codecs) has the rest about
codecs.
