// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! The suite's reference codec: the suite's own model as its decoder, and
//! an encoder that writes every field as a plain literal, which needs no
//! table, after the size updates a lowered limit requires; each can be made
//! to break one requirement. With the fault that keeps entries past an
//! oversized one, the encoder indexes every field and refers to its table,
//! evicting from it correctly but in that one case.

use base_conformance::{
    Captures, Closure, Deadline, Event, Exchange, Payload, Reason, Record, SendError, Transcript,
    Transmission,
};
use base_http_hpack_conformance::{Field, Frame, Hpack, Observation, model};
use std::collections::VecDeque;
use std::time::Duration;

/// How the codec misbehaves, if at all.
#[derive(Clone, Copy, Debug, Default)]
pub struct Faults {
    /// Decodes a block it should refuse to an empty header list.
    pub lenient: bool,
    /// Decodes each block in a fresh context, forgetting the dynamic table.
    pub forgetful: bool,
    /// Leaves each list's last field out of its block.
    pub drops_last_field: bool,
    /// Refers, for each list's first field, to a dynamic table entry it
    /// never added.
    pub refers_to_missing_entries: bool,
    /// Answers nothing.
    pub silent: bool,
    /// Answers every frame by closing.
    pub hangs_up: bool,
    /// Decodes as if the limit never changed.
    pub ignores_limits: bool,
    /// Encodes without the size updates a lowered limit requires.
    pub skips_size_updates: bool,
    /// Encodes only the final size update, not the smallest.
    pub only_final_update: bool,
    /// Decodes as if the limit could never rise above its initial 4,096.
    pub clamps_limits: bool,
    /// Encodes with a table, adding every field it does not find and
    /// referring to every field it finds, but keeps its entries when it adds
    /// one larger than the whole table, which must empty it (RFC 7541 §4.4).
    pub keeps_entries_past_an_oversized_entry: bool,
}

/// A codec, correct but for its faults.
pub struct Codec {
    faults: Faults,
    decoder: model::Decoder,
    limit: usize,
    // The encoder's table's maximum size, and the smallest limit since its
    // last block when one fell below it (RFC 7541 §4.2).
    capacity: usize,
    smallest: Option<usize>,
    // The encoder's table, newest first, when it has one.
    entries: VecDeque<Field>,
    events: VecDeque<Event<Hpack>>,
    failures: Vec<String>,
}

impl Codec {
    pub fn new(faults: Faults) -> Self {
        Self::with_table_size(faults, 4096)
    }

    fn with_table_size(faults: Faults, size: usize) -> Self {
        Self {
            faults,
            decoder: model::Decoder::new(size),
            limit: size,
            capacity: size,
            smallest: None,
            entries: VecDeque::new(),
            events: VecDeque::new(),
            failures: Vec::new(),
        }
    }

    /// Why each block the decoder refused was refused, in order.
    pub fn failures(&self) -> &[String] {
        &self.failures
    }

    fn set_limit(&mut self, limit: usize) {
        if self.faults.clamps_limits {
            self.decoder.set_limit(limit.min(4096));
        } else if !self.faults.ignores_limits {
            self.decoder.set_limit(limit);
        }
        self.limit = limit;
        if limit < self.capacity {
            self.smallest = Some(self.smallest.map_or(limit, |smallest| smallest.min(limit)));
        }
    }

    fn decode(&mut self, block: &[u8]) -> Observation {
        if self.faults.forgetful {
            self.decoder = model::Decoder::new(self.limit);
        }
        match self.decoder.decode(block) {
            Ok(fields) => Observation::Decoded(fields),
            Err(_) if self.faults.lenient => Observation::Decoded(Vec::new()),
            Err(error) => {
                self.failures.push(error.to_string());
                Observation::Failed(error.to_string())
            }
        }
    }

    fn encode(&mut self, fields: &[Field]) -> Vec<u8> {
        let mut block = Vec::new();
        // The smallest limit since the last block is signalled first, then
        // the final one (RFC 7541 §4.2, §6.3).
        if let Some(smallest) = self.smallest.take()
            && !self.faults.skips_size_updates
        {
            if !self.faults.only_final_update {
                integer(&mut block, 0x20, 5, smallest);
            }
            if self.limit != smallest || self.faults.only_final_update {
                integer(&mut block, 0x20, 5, self.limit);
            }
            // The table is evicted to the smallest limit first, and then
            // takes the final one (§4.3).
            self.capacity = smallest;
            self.evict(0);
            self.capacity = self.limit;
        }
        let count = fields.len() - usize::from(self.faults.drops_last_field);
        for (index, field) in fields[..count].iter().enumerate() {
            if index == 0 && self.faults.refers_to_missing_entries {
                // This indexed field refers beyond the static table (RFC 7541 §6.1).
                integer(&mut block, 0x80, 7, 62);
                continue;
            }
            if self.faults.keeps_entries_past_an_oversized_entry {
                self.index(&mut block, field);
                continue;
            }
            // Each field is a literal without indexing, whose name is a literal
            // too (§6.2.2).
            block.push(0);
            string(&mut block, &field.name);
            string(&mut block, &field.value);
        }
        block
    }

    // Refers to `field` in the encoder's table when it is there, after the
    // static table's 61 entries (RFC 7541 §6.1), or else writes it as a
    // literal with incremental indexing, whose name is a literal too
    // (§6.2.1), and adds it.
    fn index(&mut self, block: &mut Vec<u8>, field: &Field) {
        if let Some(position) = self.entries.iter().position(|entry| entry == field) {
            integer(block, 0x80, 7, 62 + position);
            return;
        }
        block.push(0x40);
        string(block, &field.name);
        string(block, &field.value);
        let size = entry_size(field);
        // The fault: an entry larger than the table leaves the table as it
        // was, where it must empty it (§4.4).
        if size <= self.capacity {
            self.evict(size);
            self.entries.push_front(field.clone());
        }
    }

    // Evicts the oldest entries until `room` more octets fit (§4.4).
    fn evict(&mut self, room: usize) {
        while self.entries.iter().map(entry_size).sum::<usize>() + room > self.capacity {
            self.entries.pop_back();
        }
    }
}

// An entry's size: its name's and value's lengths and 32 (RFC 7541 §4.1).
fn entry_size(field: &Field) -> usize {
    field.name.len() + field.value.len() + 32
}

// Encodes an integer in a `prefix`-bit prefix after `flags` (RFC 7541
// §5.1).
fn integer(block: &mut Vec<u8>, flags: u8, prefix: u32, mut value: usize) {
    let mask = (1usize << prefix) - 1;
    if value < mask {
        block.push(flags | value as u8);
        return;
    }
    block.push(flags | mask as u8);
    value -= mask;
    while value >= 0x80 {
        block.push(value as u8 | 0x80);
        value >>= 7;
    }
    block.push(value as u8);
}

// Encodes a string literal without Huffman coding (RFC 7541 §5.2).
fn string(block: &mut Vec<u8>, bytes: &[u8]) {
    integer(block, 0, 7, bytes.len());
    block.extend_from_slice(bytes);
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
                return Err(SendError::Encoding(Reason::new(
                    "a codec takes frames, not bytes",
                )));
            };
            let observation = match frame {
                Frame::InitialTableSize(size) => {
                    *self = Self::with_table_size(self.faults, *size);
                    continue;
                }
                Frame::TableSizeLimit(limit) => {
                    self.set_limit(*limit);
                    continue;
                }
                Frame::Block(block) => {
                    transcript.push(None, Record::Sent(block.clone()));
                    self.decode(block)
                }
                Frame::Fields(fields) => {
                    let block = self.encode(fields);
                    transcript.push(None, Record::Received(block.clone()));
                    Observation::Encoded(block)
                }
            };
            if self.faults.hangs_up {
                self.events.push_back(Event::Closed(Closure::Finished));
            } else if !self.faults.silent {
                self.events.push_back(Event::Observed(observation));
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
