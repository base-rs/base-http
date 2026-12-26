// Released under the MIT License.
// Copyright, 2026, by Samuel Williams.

pub fn text(value: impl AsRef<str>) -> String {
    value.as_ref().to_owned()
}
