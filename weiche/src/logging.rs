//! enqueue application and dependency logs on the calling thread's insomnilog queue.
use insomnilog::{ConsoleSink, LogLevel, Logger, PatternFormatter, ShutdownGuard};
use std::{
    io,
    sync::{Arc, OnceLock},
    thread,
};
/// apply the existing target and span filters to native insomnilog events.
pub use tracing::{Level, event_enabled};
use tracing_subscriber::{EnvFilter, fmt::MakeWriter};

#[doc(hidden)]
pub use insomnilog::{log_debug, log_error, log_info, log_warn};

mod field;
pub use field::{Argument, Timestamp};

/// logger shared by producers, absent until a backend is installed.
pub static LOGGER: OnceLock<Arc<Logger>> = OnceLock::new();

/// enqueue a named event, evaluating fields once and only when its filter matches.
#[macro_export]
macro_rules! log {
    (debug, $($args:tt)*) => { $crate::log!(@emit DEBUG log_debug, $($args)*) };
    (info, $($args:tt)*) => { $crate::log!(@emit INFO log_info, $($args)*) };
    (warn, $($args:tt)*) => { $crate::log!(@emit WARN log_warn, $($args)*) };
    (error, $($args:tt)*) => { $crate::log!(@emit ERROR log_error, $($args)*) };
    (@emit $level:ident $emit:ident, $message:literal $($rest:tt)*) => {
        $crate::log!(@emit $level $emit, target: module_path!(), $message $($rest)*)
    };
    (@emit $level:ident $emit:ident, target: $target:expr, $message:literal $(, $key:ident = $value:expr)* $(,)?) => {{
        if $crate::logging::event_enabled!(target: $target, $crate::logging::Level::$level, message $(, $key)*)
            && let Some(logger) = $crate::logging::LOGGER.get()
        {
            use $crate::logging::Argument as _;
            let timestamp = $crate::logging::Timestamp::now();
            // bind arguments once since insomnilog sizes each value before copying it.
            let ($($key,)*) = ($($value,)*);
            $(let $key = $key.argument();)*
            let message = $message.argument();
            let target = $target.argument();
            $crate::logging::$emit!(logger, concat!(
                r#"{"timestamp":"{}","level":""#, stringify!($level),
                r#"","target":{},"fields":{"message":{}"#,
                $(r#",""#, stringify!($key), r#"":{}"#,)* "}}"
            ), timestamp, target, message $(, $key)*);
        }
    }};
}

/// pass already formatted dependency events through the same producer queue and sink.
struct DependencyWriter(Arc<Logger>);

impl<'a> MakeWriter<'a> for DependencyWriter {
    type Writer = &'a Self;

    /// borrow the shared logger without updating its reference count on each event.
    fn make_writer(&'a self) -> Self::Writer {
        self
    }
}

impl io::Write for &DependencyWriter {
    /// the fmt layer submits a complete UTF-8 event with its trailing newline.
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let line = str::from_utf8(bytes).map_err(io::Error::other)?;
        let line = line.strip_suffix('\n').unwrap_or(line);
        insomnilog::log_info!(self.0, "{}", line);
        Ok(bytes.len())
    }

    /// the insomnilog backend flushes stdout after draining each batch.
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// register a supervised thread before it begins handling requests or watch events.
pub fn prepare_thread() {
    if LOGGER.get().is_some() {
        insomnilog::preallocate_thread();
    }
}

/// start the backend and retain its shutdown guard until the process role returns.
pub fn init(cpu: Option<usize>) -> anyhow::Result<ShutdownGuard> {
    let guard = if let Some(cpu) = cpu {
        // the backend inherits the launcher thread's affinity mask.
        thread::Builder::new()
            .name("weiche-log-init".into())
            .spawn(move || -> anyhow::Result<_> {
                super::affinity::pin(cpu)?;
                Ok(insomnilog::start(Default::default())?)
            })?
            .join()
            .map_err(|_| anyhow::anyhow!("log backend startup panicked"))??
    } else {
        insomnilog::start(Default::default())?
    };
    let sink =
        Arc::new(ConsoleSink::new(PatternFormatter::new("{message}")?, LogLevel::Trace));
    let logger = insomnilog::create_logger("weiche", vec![sink], LogLevel::Trace)?;
    let filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .json()
        .with_env_filter(filter)
        .with_writer(DependencyWriter(logger.clone()))
        .try_init()
        .map_err(anyhow::Error::msg)?;
    LOGGER.get_or_init(|| logger);
    insomnilog::preallocate_thread();
    Ok(guard)
}
