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

mod field;
pub use field::{Argument, Timestamp};

/// logger shared by producers, absent until a backend is installed.
pub static LOGGER: OnceLock<Arc<Logger>> = OnceLock::new();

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
