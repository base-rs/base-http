#!/usr/bin/env python3
# Ported from Autobahn|Testsuite, Copyright (c) typedef int GmbH, and modified by Samuel Williams in 2026, as `license-autobahn.md` lists.
#
# Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance with the License. You may obtain a copy of the License in `license-autobahn.md`, or at http://www.apache.org/licenses/LICENSE-2.0. Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the specific language governing permissions and limitations under the License.

"""Generates `src/list.rs`, the suite's case lists, from the table below: each case's identifier, Autobahn's identifier for it, and the function that builds it, by RFC 6455 section, then permessage-deflate's.

Run `python3 scripts/cases.py` from the crate's directory after changing the table, and commit the output, which is as `cargo fmt` formats it. With `--autobahn index.json`, it checks the table against the cases of an Autobahn report.
"""

import json
import sys

M = "$crate::cases"
F = "$crate::Frame"
W = "$crate::autobahn::Writes"

def call(module, function, *arguments):
    return lambda identifier, autobahn: f"{M}::{module}::{function}(ROLE{''.join(', ' + a for a in arguments)})"

def family(module, function, *arguments):
    return lambda identifier, autobahn: f"{M}::{module}::{function}(ROLE, \"{identifier}\", \"{autobahn}\"{''.join(', ' + a for a in arguments)})"

def rust_bytes(data):
    return 'b"' + ''.join(f"\\x{b:02x}" if b < 0x20 or b >= 0x7f or b in (0x22, 0x5c) else chr(b) for b in data) + '"'

# Every section: its module and its cases, as (identifier, Autobahn's identifier or None, builder, roles).
SECTIONS = {}

BOTH = ("Server", "Client")

def add(section, identifier, autobahn, builder, roles=BOTH):
    SECTIONS.setdefault(section, []).append((identifier, autobahn, builder, roles))

# RFC 6455 section 4: the opening handshake, which Autobahn does not vary.
for identifier in ("request_in_another_case", "request_with_unknown_extension", "request_with_post", "request_without_key", "request_with_short_key", "request_without_version", "request_with_version_8"):
    add("section_4", identifier, None, call("section_4", identifier), roles=("Server",))
for identifier in ("response_in_another_case", "response_without_upgrade", "response_upgrading_to_another_protocol", "response_without_connection", "response_without_accept", "response_with_wrong_accept", "response_with_extension_not_offered", "response_with_protocol_not_offered"):
    add("section_4", identifier, None, call("section_4", identifier), roles=("Client",))

# Autobahn 3 and 4: reserved bits and opcodes.
add("section_5_2", "text_with_rsv_1", "3.1", family("section_5_2", "reserved_bits", f'{F}::text("Hello, world!")', "1"))
add("section_5_2", "text_with_rsv_2_after_text", "3.2", family("section_5_2", "reserved_bits_after_text", "2", f"{W}::Together"))
add("section_5_2", "text_with_rsv_3_after_text_in_separate_writes", "3.3", family("section_5_2", "reserved_bits_after_text", "3", f"{W}::Each"))
add("section_5_2", "text_with_rsv_4_after_text_in_1_byte_writes", "3.4", family("section_5_2", "reserved_bits_after_text", "4", f"{W}::Bytes"))
add("section_5_2", "binary_with_rsv_5", "3.5", family("section_5_2", "reserved_bits", f'{F}::binary(b"\\x00\\xff\\xfe\\xfd\\xfc\\xfb\\x00\\xff")', "5"))
# Autobahn's description of 3.6 says a ping, but it sends a binary message.
add("section_5_2", "binary_with_rsv_6", "3.6", family("section_5_2", "reserved_bits", f'{F}::binary("Hello, world!")', "6"))
add("section_5_2", "close_with_rsv_7", "3.7", family("section_5_2", "reserved_bits", f'{F}::close_with("")', "7"))
for (base, codes) in (("4.1", (3, 4, 5, 6, 7)), ("4.2", (11, 12, 13, 14, 15))):
    first, second, third, fourth, fifth = codes
    add("section_5_2", f"reserved_opcode_{first}", f"{base}.1", family("section_5_2", "reserved_opcode", str(first), "false"))
    add("section_5_2", f"reserved_opcode_{second}_with_payload", f"{base}.2", family("section_5_2", "reserved_opcode", str(second), "true"))
    add("section_5_2", f"reserved_opcode_{third}_after_text", f"{base}.3", family("section_5_2", "reserved_opcode_after_text", str(third), "false", f"{W}::Together"))
    add("section_5_2", f"reserved_opcode_{fourth}_with_payload_after_text", f"{base}.4", family("section_5_2", "reserved_opcode_after_text", str(fourth), "true", f"{W}::Together"))
    add("section_5_2", f"reserved_opcode_{fifth}_after_text_in_1_byte_writes", f"{base}.5", family("section_5_2", "reserved_opcode_after_text", str(fifth), "true", f"{W}::Bytes"))

# Autobahn 5: fragmentation.
add("section_5_4", "fragmented_ping", "5.1", family("section_5_4", "fragmented_control", "0x9"))
add("section_5_4", "fragmented_pong", "5.2", family("section_5_4", "fragmented_control", "0xA"))
for (suffix, writes, number) in (("", "Together", 3), ("_in_separate_writes", "Each", 4), ("_in_1_byte_writes", "Bytes", 5)):
    add("section_5_4", f"text_in_two_fragments{suffix}", f"5.{number}", family("section_5_4", "text_in_two_fragments", f"{W}::{writes}"))
for (suffix, writes, number) in (("", "Together", 6), ("_in_separate_writes", "Each", 7), ("_in_1_byte_writes", "Bytes", 8)):
    add("section_5_4", f"ping_between_fragments{suffix}", f"5.{number}", family("section_5_4", "ping_between_fragments", f"{W}::{writes}"))
for (kind, fin, start) in (("final", "true", 9), ("unfinished", "false", 12)):
    for (offset, (suffix, writes)) in enumerate((("", "Together"), ("_in_separate_writes", "Each"), ("_in_1_byte_writes", "Bytes"))):
        add("section_5_4", f"{kind}_continuation_first{suffix}", f"5.{start + offset}", family("section_5_4", "continuation_first", fin, f"{W}::{writes}"))
add("section_5_4", "continuation_after_message", "5.15", call("section_5_4", "continuation_after_message"))
add("section_5_4", "unfinished_continuations_around_text", "5.16", family("section_5_4", "continuations_around_text", "false"))
add("section_5_4", "final_continuations_around_text", "5.17", family("section_5_4", "continuations_around_text", "true"))
add("section_5_4", "text_within_text", "5.18", call("section_5_4", "text_within_text"))
add("section_5_4", "pings_between_fragments_over_time", "5.19", family("section_5_4", "pings_between_fragments_over_time", f"{W}::Together"))
add("section_5_4", "pings_between_fragments_over_time_in_separate_writes", "5.20", family("section_5_4", "pings_between_fragments_over_time", f"{W}::Each"))

# Autobahn 2: pings and pongs.
add("section_5_5", "empty_ping", "2.1", family("section_5_5", "ping", '""'))
add("section_5_5", "ping_with_text", "2.2", family("section_5_5", "ping", '"Hello, world!"'))
add("section_5_5", "ping_with_binary", "2.3", family("section_5_5", "ping", 'b"\\x00\\xff\\xfe\\xfd\\xfc\\xfb\\x00\\xff"'))
add("section_5_5", "ping_of_125_bytes", "2.4", family("section_5_5", "ping", '$crate::Bytes::repeat(b"\\xfe", 125)'))
add("section_5_5", "ping_of_126_bytes", "2.5", call("section_5_5", "ping_of_126_bytes"))
add("section_5_5", "ping_in_1_byte_writes", "2.6", call("section_5_5", "ping_in_1_byte_writes"))
add("section_5_5", "unsolicited_empty_pong", "2.7", family("section_5_5", "unsolicited_pong", '""'))
add("section_5_5", "unsolicited_pong", "2.8", family("section_5_5", "unsolicited_pong", '"unsolicited pong payload"'))
add("section_5_5", "unsolicited_pong_then_ping", "2.9", call("section_5_5", "unsolicited_pong_then_ping"))
add("section_5_5", "ten_pings", "2.10", family("section_5_5", "ten_pings", "None"))
add("section_5_5", "ten_pings_in_1_byte_writes", "2.11", family("section_5_5", "ten_pings", "Some(1)"))

# Autobahn 1, 9 and 10: data frames.
for (kind, number, binary) in (("text", 1, "false"), ("binary", 2, "true")):
    for (index, length) in enumerate((0, 125, 126, 127, 128, 65535, 65536), 1):
        add("section_5_6", f"{kind}_of_{length}_bytes", f"1.{number}.{index}", family("section_5_6", "message_of_length", binary, str(length), "None"))
    add("section_5_6", f"{kind}_of_65536_bytes_in_997_byte_writes", f"1.{number}.8", family("section_5_6", "message_of_length", binary, "65536", "Some(997)"))
SIZES = ((64 << 10, "64_kib"), (256 << 10, "256_kib"), (1 << 20, "1_mib"), (4 << 20, "4_mib"), (8 << 20, "8_mib"), (16 << 20, "16_mib"))
for (index, ((length, name), seconds)) in enumerate(zip(SIZES, (10, 10, 100, 100, 100, 100)), 1):
    add("section_5_6", f"text_of_{name}", f"9.1.{index}", family("section_5_6", "large_message", "0x1", 'b"BAsd7&jh23"', str(length), str(seconds)))
for (index, ((length, name), seconds)) in enumerate(zip(SIZES, (10, 10, 10, 10, 100, 100)), 1):
    add("section_5_6", f"binary_of_{name}", f"9.2.{index}", family("section_5_6", "large_message", "0x2", 'b"\\x00\\xfe\\x23\\xfa\\xf0"', str(length), str(seconds)))
FRAGMENTS = ((64, "64_byte"), (256, "256_byte"), (1 << 10, "1_kib"), (4 << 10, "4_kib"), (16 << 10, "16_kib"), (64 << 10, "64_kib"), (256 << 10, "256_kib"), (1 << 20, "1_mib"), (4 << 20, "4_mib"))
for (index, (size, name)) in enumerate(FRAGMENTS, 1):
    add("section_5_6", f"text_of_4_mib_in_{name}_fragments", f"9.3.{index}", family("section_5_6", "fragmented_message", "0x1", 'b"*"', str(size)))
for (index, (size, name)) in enumerate(FRAGMENTS, 1):
    # Autobahn's 9.4.1 sends 0xFE, and its others `*`.
    pattern = 'b"\\xfe"' if index == 1 else 'b"*"'
    add("section_5_6", f"binary_of_4_mib_in_{name}_fragments", f"9.4.{index}", family("section_5_6", "fragmented_message", "0x2", pattern, str(size)))
for (kind, number, code, pattern) in (("text", 5, "0x1", 'b"BAsd7&jh23"'), ("binary", 6, "0x2", 'b"\\x00\\xfe\\x23\\xfa\\xf0"')):
    for (index, chop) in enumerate((64, 128, 256, 512, 1024, 2048), 1):
        add("section_5_6", f"{kind}_of_1_mib_in_{chop}_byte_writes", f"9.{number}.{index}", family("section_5_6", "chopped_message", code, pattern, str(chop)))
for (kind, number, code) in (("text", 7, "0x1"), ("binary", 8, "0x2")):
    for (index, (length, seconds)) in enumerate(((0, 60), (16, 60), (64, 60), (256, 120), (1024, 240), (4096, 480)), 1):
        add("section_5_6", f"thousand_{kind}s_of_{length}_bytes", f"9.{number}.{index}", family("section_5_6", "round_trips", code, str(length), str(seconds)))
add("section_5_6", "text_in_1300_byte_fragments", "10.1.1", call("section_5_6", "text_in_1300_byte_fragments"))

# Autobahn 7: closing.
add("section_7", "close_after_text", "7.1.1", call("section_7", "close_after_text"))
add("section_7", "close_after_close", "7.1.2", family("section_7", "frames_after_close", "None", f'vec![{F}::close_with("")]'))
add("section_7", "ping_after_close", "7.1.3", family("section_7", "frames_after_close", "None", f'vec![{F}::ping("")]'))
add("section_7", "text_after_close", "7.1.4", family("section_7", "frames_after_close", "None", f'vec![{F}::text("Hello World!")]'))
add("section_7", "close_between_fragments", "7.1.5", family("section_7", "frames_after_close", f'Some({F}::text("fragment1").fin(false))', f'vec![{F}::continuation("fragment2")]'))
add("section_7", "close_behind_messages", "7.1.6", call("section_7", "close_behind_messages"))
add("section_7", "empty_close", "7.3.1", family("section_7", "close_payload", '""'))
add("section_7", "close_of_1_byte", "7.3.2", family("section_7", "invalid_close_payload", '"a"', "&[$crate::autobahn::PROTOCOL_ERROR]"))
add("section_7", "close_with_code", "7.3.3", family("section_7", "close_payload", 'b"\\x03\\xe8"'))
add("section_7", "close_with_reason", "7.3.4", family("section_7", "close_payload", 'b"\\x03\\xe8Hello World!"'))
add("section_7", "close_of_125_bytes", "7.3.5", family("section_7", "close_payload", f'[&b"\\x03\\xe8"[..], &[b\'*\'; 123]].concat()'))
add("section_7", "close_of_126_bytes", "7.3.6", call("section_7", "close_of_126_bytes"))
add("section_7", "close_with_invalid_utf8_reason", "7.5.1", call("section_7", "close_with_invalid_utf8_reason"))
for (index, code) in enumerate((1000, 1001, 1002, 1003, 1007, 1008, 1009, 1010, 1011, 3000, 3999, 4000, 4999), 1):
    add("section_7", f"close_with_valid_code_{code}", f"7.7.{index}", family("section_7", "valid_code", str(code)))
for (index, code) in enumerate((0, 999, 1004, 1005, 1006, 1016, 1100, 2000, 2999), 1):
    add("section_7", f"close_with_invalid_code_{code}", f"7.9.{index}", family("section_7", "invalid_code", str(code)))
add("section_7", "close_with_code_5000", "7.13.1", family("section_7", "undefined_code", "5000"))
add("section_7", "close_with_code_65535", "7.13.2", family("section_7", "undefined_code", "65535"))

# Autobahn 6: UTF-8.
add("section_8_1", "empty_text", "6.1.1", call("section_8_1", "empty_text"))
add("section_8_1", "empty_text_in_empty_fragments", "6.1.2", call("section_8_1", "empty_text_in_empty_fragments"))
add("section_8_1", "text_between_empty_fragments", "6.1.3", call("section_8_1", "text_between_empty_fragments"))
add("section_8_1", "utf8_text", "6.2.1", call("section_8_1", "utf8_text"))
add("section_8_1", "utf8_text_in_two_fragments", "6.2.2", call("section_8_1", "utf8_text_in_two_fragments"))
add("section_8_1", "utf8_text_in_1_byte_fragments", "6.2.3", family("section_8_1", "utf8_text_in_1_byte_fragments", '"Hello-\\u{b5}@\\u{df}\\u{f6}\\u{e4}\\u{fc}\\u{e0}\\u{e1}-UTF-8!!".as_bytes()'))
add("section_8_1", "kosme_in_1_byte_fragments", "6.2.4", family("section_8_1", "utf8_text_in_1_byte_fragments", 'b"\\xce\\xba\\xe1\\xbd\\xb9\\xcf\\x83\\xce\\xbc\\xce\\xb5"'))
add("section_8_1", "surrogate_in_text", "6.3.1", family("section_8_1", "surrogate_in_text", "None"))
add("section_8_1", "surrogate_in_1_byte_fragments", "6.3.2", family("section_8_1", "surrogate_in_text", "Some(1)"))
add("section_8_1", "invalid_code_point_in_fragments", "6.4.1", family("section_8_1", "invalid_in_fragments", "11"))
add("section_8_1", "invalid_byte_in_fragments", "6.4.2", family("section_8_1", "invalid_in_fragments", "12"))
add("section_8_1", "invalid_code_point_in_pieces", "6.4.3", family("section_8_1", "invalid_in_pieces", "11"))
add("section_8_1", "invalid_byte_in_pieces", "6.4.4", family("section_8_1", "invalid_in_pieces", "12"))
UTF8 = (
    ("valid_sequence", 5), ("valid_prefix", 11), ("first_of_length", 4), ("first_of_length_5_or_6", 2), ("last_of_length", 4),
    ("last_of_length_4_to_6", 3), ("boundary", 5), ("unexpected_continuation", 8), ("lonely_start", 5), ("missing_last_continuation", 10),
    ("concatenated_incomplete", 1), ("impossible_bytes", 3), ("overlong_ascii", 5), ("maximum_overlong", 5), ("overlong_nul", 5),
    ("single_surrogate", 7), ("paired_surrogates", 8), ("noncharacter", 34), ("special", 7),
)
for (offset, (name, count)) in enumerate(UTF8):
    number = 5 + offset
    for index in range(1, count + 1):
        add("section_8_1", f"utf8_{name}_{index}", f"6.{number}.{index}", family("section_8_1", "sequence", str(number), str(index)))

# Autobahn 12 and 13: permessage-deflate, RFC 7692.
D = "$crate::model::data::Data"
N = "$crate::cases::permessage_deflate::Negotiated"
KIB = 1 << 10
def size_name(size, unit):
    return f"{size // KIB}_kib" if size >= KIB else f"{size}_{unit}"
# Autobahn's MSG_SIZES: each message's length, the case's seconds, and the fragment size, or 0.
MESSAGE_SIZES = [(16, 60, 0), (64, 60, 0), (256, 120, 0), (KIB, 240, 0), (4 * KIB, 480, 0)] + [(size * KIB, 480, 0) for size in (8, 16, 32, 64, 128)] + [(size * KIB, 480, 256) for size in (8, 16, 32, 64, 128)] + [(128 * KIB, 480, fragment) for fragment in (KIB, 4 * KIB, 32 * KIB)]
def compressed(data, number, negotiated, suffix):
    for (index, (length, seconds, fragment)) in enumerate(MESSAGE_SIZES, 1):
        fragments = f"_in_{size_name(fragment, 'byte')}_fragments" if fragment else ""
        identifier = f"compressed_{data[1]}_of_{size_name(length, 'bytes')}{fragments}{suffix}"
        add("permessage_deflate", identifier, f"{number}.{index}", family("permessage_deflate", "compressed_messages", f"{D}::{data[0]}", str(length), str(fragment), str(seconds), f"{N}::{negotiated}"))
for (index, data) in enumerate((("Json", "json"), ("Bitmap", "bitmap"), ("Faust", "german_text"), ("Html", "html"), ("Pdf", "pdf")), 1):
    compressed(data, f"12.{index}", "Default", "")
for (index, (negotiated, suffix)) in enumerate((("Default", "with_default_parameters"), ("NoContextTakeover", "without_context_takeover"), ("Window9", "with_9_bit_windows"), ("Window15", "with_15_bit_windows"), ("Window9NoContextTakeover", "with_9_bit_windows_without_context_takeover"), ("Window15NoContextTakeover", "with_15_bit_windows_without_context_takeover"), ("Fallback", "with_fallback_offers")), 1):
    compressed(("Json", "json"), f"13.{index}", negotiated, "_" + suffix)

ORDER = ("section_4", "section_5_2", "section_5_4", "section_5_5", "section_5_6", "section_7", "section_8_1", "permessage_deflate")

def autobahn_order(identifier):
    return [int(part) for part in identifier.split(".")]

def cases(role):
    output = []
    for section in ORDER:
        output.append(f"\t\t\t{section} {{")
        for (identifier, autobahn, builder, roles) in SECTIONS[section]:
            if role in roles:
                expression = builder(identifier, autobahn).replace("ROLE", "$crate::__base_conformance::Role::" + role)
                output.append(f"\t\t\t\t{identifier} => {expression},")
        output.append("\t\t\t}")
    return "\n".join(output)

def arms(role):
    """The arms of `case`'s match for `role`: each case's identifier and the expression that builds it."""
    output = []
    for section in ORDER:
        for (identifier, autobahn, builder, roles) in SECTIONS[section]:
            if role in roles:
                expression = builder(identifier, autobahn).replace("ROLE", "Role::" + role).replace("$crate::", "crate::")
                output.append(f"            \"{identifier}\" => {expression},")
    return "\n".join(output)

def entry(identifier, upstream):
    """An entry of the table, wrapped as rustfmt wraps a tuple whose elements are wider than its default `fn_call_width` of 60."""
    tuple = f'("{identifier}", "{upstream}")'
    if len(tuple) - 2 <= 60:
        return f"    {tuple}"
    return f'    (\n        "{identifier}",\n        "{upstream}",\n    )'

# The notice of the generated list, which carries Autobahn's cases, as this script does.
NOTICE = """// Ported from Autobahn|Testsuite, Copyright (c) typedef int GmbH, and modified by Samuel Williams in 2026, as `license-autobahn.md` lists.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance with the License. You may obtain a copy of the License in `license-autobahn.md`, or at http://www.apache.org/licenses/LICENSE-2.0. Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the specific language governing permissions and limitations under the License.
"""

def generate():
    entries = [entry for section in ORDER for entry in SECTIONS[section]]
    autobahn = [entry[1] for entry in entries if entry[1] is not None]
    assert len(set(autobahn)) == len(autobahn), "an Autobahn case is listed twice"
    # A case is named by its role and identifier, so only a role's identifiers must differ.
    for role in BOTH:
        identifiers = [entry[0] for entry in entries if role in entry[3]]
        assert len(set(identifiers)) == len(identifiers), f"an identifier is listed twice for the {role.lower()}"
    count = {role: sum(role in entry[3] for entry in entries) for role in BOTH}
    written = {role: count[role] - len(autobahn) for role in BOTH}
    table = ",\n".join(entry(identifier, upstream) for (identifier, upstream, _, _) in entries if upstream is not None)
    return f"""{NOTICE}
// @generated by `scripts/cases.py` from its table; do not edit.

//! The suite's case lists, for servers and for clients: the {len(autobahn)} cases ported from Autobahn|Testsuite, run for both, after {written["Server"]} server cases and {written["Client"]} client cases of the opening handshake written from RFC 6455's text.

use base_conformance::{{Case, Role}};

#[doc(hidden)]
#[macro_export]
macro_rules! __websocket_server_cases {{
	($($mode:tt)*) => {{
		$crate::__base_conformance::expand_cases! {{ ($($mode)*) protocol: $crate::WebSocket;
{cases("Server")}
		}}
	}};
}}

#[doc(hidden)]
#[macro_export]
macro_rules! __websocket_client_cases {{
	($($mode:tt)*) => {{
		$crate::__base_conformance::expand_cases! {{ ($($mode)*) protocol: $crate::WebSocket;
{cases("Client")}
		}}
	}};
}}

/// The case of `role` named `identifier`, built alone, as a test of one case builds it, rather than with every case of its list.
// Its arms are written as the lists' are, one to a line.
#[rustfmt::skip]
pub fn case(role: Role, identifier: &str) -> Option<Case<crate::WebSocket>> {{
    Some(match role {{
        Role::Server => match identifier {{
{arms("Server")}
            _ => return None,
        }},
        Role::Client => match identifier {{
{arms("Client")}
            _ => return None,
        }},
    }})
}}

/// Each case ported from Autobahn: its identifier, the same as a server case and as a client case, and Autobahn's identifier for it, in the lists' order.
pub const AUTOBAHN: &[(&str, &str)] = &[
{table},
];
"""

def main(arguments):
    if arguments[:1] == ["--autobahn"]:
        report = json.load(open(arguments[1]))
        upstream = set(next(iter(report.values())))
        listed = {autobahn for cases in SECTIONS.values() for (_, autobahn, _, _) in cases if autobahn is not None}
        print("missing:", sorted(upstream - listed, key=autobahn_order))
        print("extra:", sorted(listed - upstream, key=autobahn_order))
        return
    with open("src/list.rs", "w") as file:
        file.write(generate())

main(sys.argv[1:])
