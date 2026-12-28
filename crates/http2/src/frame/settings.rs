// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

use super::{
    FRAME_SIZE_LIMIT_RANGE, Flags, FrameHeader, FrameType, HEADER_SIZE, INITIAL_FRAME_SIZE_LIMIT,
    StreamId, WINDOW_SIZE_LIMIT,
};
use crate::{ConnectionError, ErrorCode};
use std::fmt;

/// A SETTINGS parameter's identifier. Unknown identifiers are ignored.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct SettingId(pub u16);

impl SettingId {
    /// `SETTINGS_HEADER_TABLE_SIZE` ([RFC 9113 §6.5.2](https://www.rfc-editor.org/rfc/rfc9113.html#section-6.5.2)).
    pub const HEADER_TABLE_SIZE: Self = Self(0x1);
    /// `SETTINGS_ENABLE_PUSH` ([RFC 9113 §6.5.2](https://www.rfc-editor.org/rfc/rfc9113.html#section-6.5.2)).
    pub const ENABLE_PUSH: Self = Self(0x2);
    /// `SETTINGS_MAX_CONCURRENT_STREAMS` ([RFC 9113 §6.5.2](https://www.rfc-editor.org/rfc/rfc9113.html#section-6.5.2)).
    pub const CONCURRENT_STREAM_COUNT_LIMIT: Self = Self(0x3);
    /// `SETTINGS_INITIAL_WINDOW_SIZE` ([RFC 9113 §6.5.2](https://www.rfc-editor.org/rfc/rfc9113.html#section-6.5.2)).
    pub const INITIAL_WINDOW_SIZE: Self = Self(0x4);
    /// `SETTINGS_MAX_FRAME_SIZE` ([RFC 9113 §6.5.2](https://www.rfc-editor.org/rfc/rfc9113.html#section-6.5.2)), within [`FRAME_SIZE_LIMIT_RANGE`](super::FRAME_SIZE_LIMIT_RANGE).
    pub const FRAME_SIZE_LIMIT: Self = Self(0x5);
    /// `SETTINGS_MAX_HEADER_LIST_SIZE` ([RFC 9113 §6.5.2](https://www.rfc-editor.org/rfc/rfc9113.html#section-6.5.2)).
    pub const HEADER_LIST_SIZE_LIMIT: Self = Self(0x6);
    /// `SETTINGS_ENABLE_CONNECT_PROTOCOL` ([RFC 8441 §3](https://www.rfc-editor.org/rfc/rfc8441.html#section-3)).
    pub const ENABLE_CONNECT_PROTOCOL: Self = Self(0x8);
    /// `SETTINGS_NO_RFC7540_PRIORITIES` ([RFC 9218 §2.1](https://www.rfc-editor.org/rfc/rfc9218.html#section-2.1)).
    pub const NO_RFC7540_PRIORITIES: Self = Self(0x9);
}

impl fmt::Debug for SettingId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match *self {
            Self::HEADER_TABLE_SIZE => "HEADER_TABLE_SIZE",
            Self::ENABLE_PUSH => "ENABLE_PUSH",
            Self::CONCURRENT_STREAM_COUNT_LIMIT => "CONCURRENT_STREAM_COUNT_LIMIT",
            Self::INITIAL_WINDOW_SIZE => "INITIAL_WINDOW_SIZE",
            Self::FRAME_SIZE_LIMIT => "FRAME_SIZE_LIMIT",
            Self::HEADER_LIST_SIZE_LIMIT => "HEADER_LIST_SIZE_LIMIT",
            Self::ENABLE_CONNECT_PROTOCOL => "ENABLE_CONNECT_PROTOCOL",
            Self::NO_RFC7540_PRIORITIES => "NO_RFC7540_PRIORITIES",
            Self(id) => return write!(formatter, "SettingId({id:#x})"),
        };
        formatter.write_str(name)
    }
}

/// One parameter of a SETTINGS frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Setting {
    pub id: SettingId,
    pub value: u32,
}

impl Setting {
    /// The parameter's six bytes.
    #[inline]
    pub fn encode(&self) -> [u8; 6] {
        let id = self.id.0.to_be_bytes();
        let value = self.value.to_be_bytes();
        [id[0], id[1], value[0], value[1], value[2], value[3]]
    }

    /// The header of a SETTINGS frame of `count` parameters.
    #[inline]
    pub fn frame_header(count: usize) -> [u8; HEADER_SIZE] {
        FrameHeader {
            payload_size: (count * 6) as u32,
            kind: FrameType::SETTINGS,
            flags: Flags::NONE,
            stream: StreamId::ZERO,
        }
        .encode()
    }
}

/// The parameters of a SETTINGS frame, in order, borrowed from its payload.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct SettingsIter<'a> {
    payload: &'a [u8],
}

impl<'a> SettingsIter<'a> {
    /// The parameters of `payload`, whose size is a multiple of six.
    pub(crate) fn new(payload: &'a [u8]) -> Self {
        debug_assert_eq!(payload.len() % 6, 0);
        Self { payload }
    }
}

impl Iterator for SettingsIter<'_> {
    type Item = Setting;

    #[inline]
    fn next(&mut self) -> Option<Setting> {
        let (setting, rest) = self.payload.split_first_chunk::<6>()?;
        self.payload = rest;
        Some(Setting {
            id: SettingId(u16::from_be_bytes([setting[0], setting[1]])),
            value: u32::from_be_bytes([setting[2], setting[3], setting[4], setting[5]]),
        })
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let count = self.payload.len() / 6;
        (count, Some(count))
    }
}

impl ExactSizeIterator for SettingsIter<'_> {}

impl fmt::Debug for SettingsIter<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_list().entries(*self).finish()
    }
}

/// The parameters one endpoint has set, each starting at the initial value
/// RFC 9113 §6.5.2 gives it, or its extension's.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Settings {
    /// `SETTINGS_HEADER_TABLE_SIZE`.
    pub header_table_size: u32,
    /// `SETTINGS_ENABLE_PUSH`.
    pub enable_push: bool,
    /// `SETTINGS_MAX_CONCURRENT_STREAMS`; `None` is unlimited, the initial
    /// value.
    pub concurrent_stream_count_limit: Option<u32>,
    /// `SETTINGS_INITIAL_WINDOW_SIZE`.
    pub initial_window_size: u32,
    /// `SETTINGS_MAX_FRAME_SIZE`, within [`FRAME_SIZE_LIMIT_RANGE`].
    pub frame_size_limit: u32,
    /// `SETTINGS_MAX_HEADER_LIST_SIZE`; `None` is unlimited, the initial
    /// value.
    pub header_list_size_limit: Option<u32>,
    /// `SETTINGS_ENABLE_CONNECT_PROTOCOL`.
    pub enable_connect_protocol: bool,
    /// `SETTINGS_NO_RFC7540_PRIORITIES`.
    pub no_rfc7540_priorities: bool,
}

impl Settings {
    /// Every parameter's initial value.
    pub const INITIAL: Self = Self {
        header_table_size: 4096,
        enable_push: true,
        concurrent_stream_count_limit: None,
        initial_window_size: 65_535,
        frame_size_limit: INITIAL_FRAME_SIZE_LIMIT,
        header_list_size_limit: None,
        enable_connect_protocol: false,
        no_rfc7540_priorities: false,
    };

    /// Apply a received parameter, rejecting a value RFC 9113 §6.5.2 or its
    /// extension forbids: a boolean other than 0 or 1, a window above
    /// 2³¹−1 (`FLOW_CONTROL_ERROR`), a frame size outside 2¹⁴ to 2²⁴−1, and
    /// extended CONNECT withdrawn once enabled (RFC 8441 §3). Unknown
    /// parameters are ignored.
    pub fn apply(&mut self, setting: Setting) -> Result<(), ConnectionError> {
        let Setting { id, value } = setting;
        let boolean = |reason| match value {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(ConnectionError::protocol(reason)),
        };
        match id {
            SettingId::HEADER_TABLE_SIZE => self.header_table_size = value,
            SettingId::ENABLE_PUSH => {
                self.enable_push = boolean("SETTINGS_ENABLE_PUSH is not 0 or 1")?
            }
            SettingId::CONCURRENT_STREAM_COUNT_LIMIT => {
                self.concurrent_stream_count_limit = Some(value)
            }
            SettingId::INITIAL_WINDOW_SIZE => {
                if value > WINDOW_SIZE_LIMIT {
                    return Err(ConnectionError::new(
                        ErrorCode::FLOW_CONTROL_ERROR,
                        "SETTINGS_INITIAL_WINDOW_SIZE above 2^31-1",
                    ));
                }
                self.initial_window_size = value;
            }
            SettingId::FRAME_SIZE_LIMIT => {
                if !FRAME_SIZE_LIMIT_RANGE.contains(&value) {
                    return Err(ConnectionError::protocol(
                        "SETTINGS_MAX_FRAME_SIZE out of range",
                    ));
                }
                self.frame_size_limit = value;
            }
            SettingId::HEADER_LIST_SIZE_LIMIT => self.header_list_size_limit = Some(value),
            SettingId::ENABLE_CONNECT_PROTOCOL => {
                let enabled = boolean("SETTINGS_ENABLE_CONNECT_PROTOCOL is not 0 or 1")?;
                if self.enable_connect_protocol && !enabled {
                    return Err(ConnectionError::protocol(
                        "SETTINGS_ENABLE_CONNECT_PROTOCOL withdrawn",
                    ));
                }
                self.enable_connect_protocol = enabled;
            }
            SettingId::NO_RFC7540_PRIORITIES => {
                self.no_rfc7540_priorities =
                    boolean("SETTINGS_NO_RFC7540_PRIORITIES is not 0 or 1")?;
            }
            _ => {}
        }
        Ok(())
    }

    /// The parameters whose values differ from `previous`, as a SETTINGS
    /// frame sends them, in identifier order. An unlimited value cannot be
    /// sent, so a change to unlimited is left out.
    pub fn changes(&self, previous: &Self) -> impl Iterator<Item = Setting> + '_ {
        let previous = *previous;
        let boolean = u32::from;
        [
            (
                SettingId::HEADER_TABLE_SIZE,
                Some(self.header_table_size),
                Some(previous.header_table_size),
            ),
            (
                SettingId::ENABLE_PUSH,
                Some(boolean(self.enable_push)),
                Some(boolean(previous.enable_push)),
            ),
            (
                SettingId::CONCURRENT_STREAM_COUNT_LIMIT,
                self.concurrent_stream_count_limit,
                previous.concurrent_stream_count_limit,
            ),
            (
                SettingId::INITIAL_WINDOW_SIZE,
                Some(self.initial_window_size),
                Some(previous.initial_window_size),
            ),
            (
                SettingId::FRAME_SIZE_LIMIT,
                Some(self.frame_size_limit),
                Some(previous.frame_size_limit),
            ),
            (
                SettingId::HEADER_LIST_SIZE_LIMIT,
                self.header_list_size_limit,
                previous.header_list_size_limit,
            ),
            (
                SettingId::ENABLE_CONNECT_PROTOCOL,
                Some(boolean(self.enable_connect_protocol)),
                Some(boolean(previous.enable_connect_protocol)),
            ),
            (
                SettingId::NO_RFC7540_PRIORITIES,
                Some(boolean(self.no_rfc7540_priorities)),
                Some(boolean(previous.no_rfc7540_priorities)),
            ),
        ]
        .into_iter()
        .filter_map(|(id, value, previous)| match value {
            Some(value) if Some(value) != previous => Some(Setting { id, value }),
            _ => None,
        })
    }
}

impl Default for Settings {
    fn default() -> Self {
        Self::INITIAL
    }
}
