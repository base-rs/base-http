// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! The HPACK conformance suite: RFC 7541's cases and the whole of
//! hpack-test-case, run against a fresh decoder and encoder for each case.

use base_conformance::{
    Captures, CaseRun, Completed, Deadline, Event, Exchange, Payload, Reason, Record, SendError,
    Transcript, Transmission,
};
use base_http_hpack::{
    DEFAULT_TABLE_SIZE, Decoder, DecoderOptions, Encoder, EncoderOptions, Indexing,
};
use base_http_hpack_conformance::{Field, Frame, Hpack, Observation};
use std::collections::VecDeque;
use std::time::Duration;

// One decoding context and one encoding context, as an HTTP/2 connection
// has, answering each frame at once.
struct Codec {
    decoder: Decoder,
    encoder: Encoder,
    events: VecDeque<Event<Hpack>>,
}

impl Codec {
    // Contexts whose tables start at `initial`, as both ends agreed.
    fn new(initial: usize) -> Self {
        Self {
            // The suite tests HPACK, not the limits HTTP/2 places on a
            // field section.
            decoder: Decoder::new(DecoderOptions {
                table_size_limit: initial,
                initial_table_size: initial,
                section_size_limit: usize::MAX,
                field_count_limit: usize::MAX,
                ..DecoderOptions::default()
            }),
            encoder: Encoder::new(EncoderOptions {
                initial_table_size: initial,
                ..EncoderOptions::default()
            }),
            events: VecDeque::new(),
        }
    }

    fn frame(&mut self, frame: &Frame, transcript: &mut Transcript<Hpack>) {
        match frame {
            Frame::InitialTableSize(size) => *self = Self::new(*size),
            Frame::TableSizeLimit(limit) => {
                self.decoder.set_table_size_limit(*limit);
                self.encoder.set_table_size_limit(*limit);
            }
            Frame::Block(block) => {
                transcript.push(None, Record::Sent(block.clone()));
                let mut fields = Vec::new();
                let decoded = self.decoder.decode_block(block, |field| {
                    fields.push(Field::new(field.name(), field.value()));
                });
                let observation = match decoded {
                    Ok(_) => Observation::Decoded(fields),
                    Err(error) => Observation::Failed(error.to_string()),
                };
                self.events.push_back(Event::Observed(observation));
            }
            Frame::Fields(fields) => {
                let mut block = Vec::new();
                let mut encoder = self.encoder.begin_block(&mut block);
                for field in fields {
                    encoder.encode(&field.name, &field.value, Indexing::Incremental);
                }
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
            match payload {
                Payload::Frame(frame) => self.frame(frame, transcript),
                Payload::Bytes(_) => {
                    return Err(SendError::Encoding(Reason::new(
                        "a codec takes frames, not bytes",
                    )));
                }
            }
        }
        Ok(())
    }

    fn close_sending(&mut self, _: &mut Transcript<Hpack>) -> Result<(), Reason> {
        Ok(())
    }

    fn wait(&mut self, _: Duration) {}

    fn deadline(&self, _: Duration) -> Deadline {
        Deadline::none()
    }

    fn receive(&mut self, _: &Deadline, _: &mut Transcript<Hpack>) -> Option<Event<Hpack>> {
        self.events.pop_front()
    }
}

fn run(case: CaseRun<Hpack>) -> Completed<Hpack> {
    case.run(&mut Codec::new(DEFAULT_TABLE_SIZE))
}

base_http_hpack_conformance::tests! { run: run }
