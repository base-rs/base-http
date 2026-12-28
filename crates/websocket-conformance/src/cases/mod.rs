// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

//! The suite's cases, grouped by the section of RFC 6455 each checks, and those of permessage-deflate, RFC 7692. Each is a function of the implementation's role, since Autobahn runs the same cases against servers and clients; a family of upstream cases is one function, with the members' parameters in the case list.
//!
//! The cases of section 4 are written from the RFC's text, as Autobahn has none for the opening handshake. The cases ported from Autobahn|Testsuite are Apache-2.0, as `license-autobahn.md` records: they keep Autobahn's frames, timings and expectations, expressed in the suite's steps, with the changes `license-autobahn.md` lists.

pub mod permessage_deflate;
pub mod section_4;
pub mod section_5_2;
pub mod section_5_4;
pub mod section_5_5;
pub mod section_5_6;
pub mod section_7;
pub mod section_8_1;
