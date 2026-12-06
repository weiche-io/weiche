//! defer timestamp rendering and string quoting until the logging thread consumes a record.
use chrono::{DateTime, SecondsFormat, Utc};
use insomnilog::{CustomEncode, Decoder};
use std::{cell::RefCell, fmt, ptr};

/// provide the native value or deferred encoding for a named field.
pub trait Argument {
    /// value copied into the producer queue.
    type Encoded<'a>
    where
        Self: 'a;
    /// prepare the value for its JSON placeholder.
    fn argument(&self) -> Self::Encoded<'_>;
}

/// copy native integer and boolean fields directly into the insomnilog queue.
macro_rules! native {
    ($($ty:ty),*) => {$(
        impl Argument for $ty {
            type Encoded<'a> = Self;
            fn argument(&self) -> Self { *self }
        }
    )*};
}
native!(usize, u64, bool);

/// optional UTF-8 field whose JSON encoding is deferred to the backend.
pub struct Quoted<'a>(Option<&'a str>);

impl Argument for str {
    type Encoded<'a> = Quoted<'a>;

    fn argument(&self) -> Quoted<'_> {
        Quoted(Some(self))
    }
}

impl Argument for Option<&str> {
    type Encoded<'a>
        = Quoted<'a>
    where
        Self: 'a;

    fn argument(&self) -> Quoted<'_> {
        Quoted(*self)
    }
}

// safety: a present string has a one-byte prefix, leaving an empty payload for null.
unsafe impl CustomEncode for Quoted<'_> {
    fn payload_size(&self) -> usize {
        self.0.map_or(0, |text| 1 + text.len())
    }

    unsafe fn encode_payload(&self, dst: *mut u8) {
        if let Some(text) = self.0 {
            unsafe {
                dst.write(1);
                ptr::copy_nonoverlapping(text.as_ptr(), dst.add(1), text.len());
            }
        }
    }

    fn decoder() -> Decoder {
        |bytes, out| {
            let Some(bytes) = bytes.get(1..) else {
                return out.write_str("null");
            };
            let text = str::from_utf8(bytes).map_err(|_| fmt::Error)?;
            write_quoted(out, text)
        }
    }
}

/// write unescaped spans and JSON escapes straight into the logger's buffer.
fn write_quoted(out: &mut dyn fmt::Write, text: &str) -> fmt::Result {
    out.write_char('"')?;
    let mut start = 0;
    for (index, byte) in text.bytes().enumerate() {
        if byte > 0x1f && byte != b'"' && byte != b'\\' {
            continue;
        }
        // only ASCII bytes need escaping, so both slice offsets are UTF-8 boundaries.
        out.write_str(&text[start..index])?;
        match byte {
            b'"' => out.write_str(r#"\""#)?,
            b'\\' => out.write_str(r"\\")?,
            b'\x08' => out.write_str(r"\b")?,
            b'\t' => out.write_str(r"\t")?,
            b'\n' => out.write_str(r"\n")?,
            b'\x0c' => out.write_str(r"\f")?,
            b'\r' => out.write_str(r"\r")?,
            _ => write!(out, "\\u{byte:04x}")?,
        }
        start = index + 1;
    }
    out.write_str(&text[start..])?;
    out.write_char('"')
}

thread_local! {
    /// cache the UTC calendar fields for the current second on the logging thread.
    static TIMESTAMP_PREFIX: RefCell<(Option<i64>, String)> = const {
        RefCell::new((None, String::new()))
    };
}

/// capture wall time on the producer and format it on the consumer.
pub struct Timestamp(i64);

impl Timestamp {
    /// sample wall time at the log call.
    pub fn now() -> Self {
        Self(Utc::now().timestamp_micros())
    }
}

// safety: both sides use the same eight-byte native-endian microsecond count.
unsafe impl CustomEncode for Timestamp {
    fn payload_size(&self) -> usize {
        size_of::<i64>()
    }

    unsafe fn encode_payload(&self, dst: *mut u8) {
        unsafe { dst.cast::<i64>().write_unaligned(self.0) }
    }

    fn decoder() -> Decoder {
        |bytes, out| {
            let micros = i64::from_ne_bytes(bytes.try_into().map_err(|_| fmt::Error)?);
            let second = micros.div_euclid(1_000_000);
            let fraction = micros.rem_euclid(1_000_000);
            TIMESTAMP_PREFIX.with(|cache| {
                let (cached_second, prefix) = &mut *cache.borrow_mut();
                if *cached_second != Some(second) {
                    let time = DateTime::from_timestamp(second, 0).ok_or(fmt::Error)?;
                    *prefix = time.to_rfc3339_opts(SecondsFormat::Secs, true);
                    // keep the UTC marker after the request's fractional seconds.
                    prefix.pop();
                    *cached_second = Some(second);
                }
                write!(out, "{prefix}.{fraction:06}Z")
            })
        }
    }
}
