# Base HTTP HPACK Conformance

A conformance suite for HPACK ([RFC 7541](https://www.rfc-editor.org/rfc/rfc7541.html)) decoders and encoders, built on [`base-conformance`](https://docs.rs/base-conformance). It runs 39 cases of RFC 7541's own, its examples of Appendix C, the decoding errors it requires, the size updates a changed limit requires of a decoder and an encoder, and an encoder's eviction from a small table, and the whole of [hpack-test-case](https://github.com/http2jp/hpack-test-case): 446 stories as six implementations encoded them, in 14 configurations, and 32 raw stories to encode. Any HPACK codec can be tested, in process, from its own tests.

The suite judges the blocks a codec encodes with a reference decoder of its own, written from RFC 7541's text. It shares no code with any implementation: it never depends on [`base-http-hpack`](https://docs.rs/base-http-hpack), any other Base protocol crate or another HPACK codec, as its manifest's `forbidden` list records and a check enforces.

## Usage

Add the suite and its scaffolding as development dependencies:

```sh
cargo add --dev base-http-hpack-conformance base-conformance
```

Then, in a test, implement `base_conformance::Exchange` for your codec: it takes each `Frame` the suite sends and answers each one with an `Observation`. A case's blocks share one decoding context and its header lists one encoding context, as an HTTP/2 connection's do, so keep one decoder and one encoder per run:

```rust,ignore
use base_conformance::{
    Captures, CaseRun, Completed, Deadline, Event, Exchange, Payload, Reason, Record, SendError,
    Transcript, Transmission,
};
use base_http_hpack_conformance::{Field, Frame, Hpack, Observation};
use std::collections::VecDeque;
use std::time::Duration;

struct Codec {
    decoder: MyDecoder,
    encoder: MyEncoder,
    events: VecDeque<Event<Hpack>>,
}

impl Codec {
    // Contexts whose dynamic tables start at `size`.
    fn new(size: usize) -> Self {
        Self {
            decoder: MyDecoder::new(size),
            encoder: MyEncoder::new(size),
            events: VecDeque::new(),
        }
    }

    // Answer one frame at once.
    fn frame(&mut self, frame: &Frame, transcript: &mut Transcript<Hpack>) {
        match frame {
            // Sent before any block: start afresh with this table size.
            Frame::InitialTableSize(size) => *self = Self::new(*size),
            // SETTINGS_HEADER_TABLE_SIZE, acknowledged: both contexts' limit.
            Frame::TableSizeLimit(limit) => {
                self.decoder.set_table_size_limit(*limit);
                self.encoder.set_table_size_limit(*limit);
            }
            Frame::Block(block) => {
                transcript.push(None, Record::Sent(block.clone()));
                let observation = match self.decoder.decode(block) {
                    Ok(fields) => Observation::Decoded(
                        fields
                            .into_iter()
                            .map(|(name, value)| Field::new(name, value))
                            .collect(),
                    ),
                    Err(error) => Observation::Failed(error.to_string()),
                };
                self.events.push_back(Event::Observed(observation));
            }
            Frame::Fields(fields) => {
                let block = self.encoder.encode(fields);
                transcript.push(None, Record::Received(block.clone()));
                self.events
                    .push_back(Event::Observed(Observation::Encoded(block)));
            }
        }
    }
}

impl Exchange<Hpack> for Codec {
    fn connect(&mut self, _: &mut Transcript<Hpack>) -> Result<(), Reason> {
        Ok(())
    }

    fn send(
        &mut self,
        transmission: &Transmission<Hpack>,
        _: &Captures,
        transcript: &mut Transcript<Hpack>,
    ) -> Result<(), SendError> {
        for payload in &transmission.payloads {
            let Payload::Frame(frame) = payload else {
                return Err(SendError::Encoding(Reason::new("a codec takes frames, not bytes")));
            };
            self.frame(frame, transcript);
        }
        Ok(())
    }

    fn close_sending(&mut self, _: &mut Transcript<Hpack>) -> Result<(), Reason> {
        Ok(())
    }

    // A codec answers at once, so nothing waits.
    fn wait(&mut self, _: Duration) {}

    fn deadline(&self, _: Duration) -> Deadline {
        Deadline::none()
    }

    fn receive(&mut self, _: &Deadline, _: &mut Transcript<Hpack>) -> Option<Event<Hpack>> {
        self.events.pop_front()
    }
}

fn run(case: CaseRun<Hpack>) -> Completed<Hpack> {
    // HTTP/2's initial table size.
    case.run(&mut Codec::new(4096))
}

base_http_hpack_conformance::tests! { run: run }
```

`MyDecoder` and `MyEncoder` stand for your codec: `decode` returns a block's header list as name and value pairs, or an error, and `encode` returns a header list's block. The suite tests HPACK, not the limits HTTP/2 places on a field section, so configure the decoder to admit sections of any size. [base-http-hpack's own run](https://github.com/base-rs/base-http/blob/main/crates/hpack/tests/hpack/conformance.rs) is a complete example.

The `tests!` macro generates one `#[test]` per case, in a module per section, such as `rfc7541::index_0` and `hpack_test_case::nghttp2_story_00`; a test passes when its case's verdict is a pass, and fails with the case's reason and transcript. List the cases your codec is known not to pass, each by its name without the module, with the reason:

```rust,ignore
base_http_hpack_conformance::tests! {
    run: run,
    expect: {
        size_update_after_a_field: failing("the decoder accepts a size update anywhere in a block"),
    }
}
```

A listed case's test passes when the case fails, and fails if the case passes, saying to remove the entry, so the list stays true. An entry that names no case fails a test of its own. `cases()` returns every case as a value, for running them another way.

## Cases

| Module | Cases |
| --- | --- |
| `rfc7541` | RFC 7541 Appendix C.2 to C.6's examples, decoded, each citing the normative text it illustrates; C.3's requests, encoded, as the limit stays and as it changes; the decoding errors of §2.3.3, §5.1, §5.2, §6.1, §6.2 and §6.3; the size updates of §4.2 after a limit is lowered, or lowered and raised again; and the table rules of §4.4 and §6.2.3 |
| `hpack_test_case` | Each story of hpack-test-case: an encoded story's blocks decoded in order, each to its header list, applying each `header_table_size` before its block; a `raw-data` story's lists encoded, and the blocks decoded by the suite's reference decoder to the same lists |

A decoding case expects each block's header list, or a decoding error; an encoding case accepts any blocks that the reference decoder decodes, in one context, to the lists sent, after the size updates each lowered limit requires.

Each case cites its requirement in the RFC's words. A case whose requirement follows from the text without being stated in it says so, beginning `Derived:`:
- a block that ends within a representation is a decoding error;
- so is a size update after a field, which §4.2 places at a block's beginning without naming any other placement a decoding error;
- so is a block that lacks the size update, or the update to the smallest limit, that §4.2 requires of an encoder after a limit is lowered.

Decoders treat all of these so. The suite does not check that an encoder keeps a field never indexed (§6.2.3), since a header list to encode carries no sensitivity.

## Maintenance

These steps are for the suite's own development, in the [base-http repository](https://github.com/base-rs/base-http/tree/main/crates/hpack-conformance).

The corpus is vendored unchanged in `fixtures/hpack-test-case`, as its `readme.md` records, by `cargo bake conformance:corpus:update hpack-test-case --revision REVISION`, which also writes the case list, `src/hpack_test_case.rs`; each case is made by `stories::story`. swift-nio's stories write `null` for a `header_table_size` they leave unchanged.

The reference decoder's static table and Huffman code, `src/model/tables.rs`, and RFC 7541's examples, `src/rfc7541/examples.rs`, are generated from RFC 7541's text: run `python3 -I scripts/rfc7541.py rfc7541.txt` in this directory, with the RFC's text from `https://www.rfc-editor.org/rfc/rfc7541.txt`.

The suite's own tests run every case against a reference codec in `tests/reference`, whose decoder is the suite's model and whose encoder writes every field as a plain literal after the size updates a lowered limit requires, so that every story and example checks the model. They also check that each decoding error is refused for the reason its requirement gives, and run every case against variants of the codec that each break one requirement, which only that requirement's cases may fail.

The vendored corpus is 66 MB on disk. crates.io's limit of 10 MiB applies to the compressed `.crate` file, which is 6.2 MiB with the corpus; `cargo bake package:size base-http-hpack-conformance` checks that it stays within 9.5 MiB.

## License

The suite is MIT, as `license.md` says. hpack-test-case is MIT too, copyright 2013 HTTP/2 Japan Community; its license file, `fixtures/hpack-test-case/LICENSE`, is beside it.

## See Also

- [`base-conformance`](https://docs.rs/base-conformance), the scaffolding the suite is built on: cases, verdicts, transcripts and the test macros.
- [`base-http-hpack`](https://docs.rs/base-http-hpack), Base's HPACK codec, which runs this suite.
- [hpack-test-case](https://github.com/http2jp/hpack-test-case), the corpus of encoded stories the suite vendors.
