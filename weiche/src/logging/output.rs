//! write stdout batches without waiting indefinitely on a stalled container pipe.
use socket2::SockRef;
use std::{
    fs::{File, FileType},
    io::{self, Write},
    os::{
        fd::{AsFd, AsRawFd},
        unix::fs::FileTypeExt,
    },
    sync::atomic::{AtomicBool, Ordering::Acquire},
    time::{Duration, Instant},
};

/// use a duplicate descriptor to bypass stdout's line buffering without
/// changing the blocking mode of the launcher's open file description.
pub struct Output {
    file: File,
    kind: FileType,
    deadline: Option<Instant>,
}

impl Output {
    /// inspect stdout once before the writer starts consuming records.
    pub fn open() -> io::Result<Self> {
        let file = File::from(io::stdout().as_fd().try_clone_to_owned()?);
        let kind = file.metadata()?.file_type();
        Ok(Self { file, kind, deadline: None })
    }

    /// allow a slow reader to catch up while running. during shutdown all
    /// remaining batches share one grace period for a blocked pipe or socket.
    pub fn write(&mut self, mut batch: &[u8], stopping: &AtomicBool) -> io::Result<()> {
        if !self.kind.is_fifo() && !self.kind.is_socket() {
            return self.file.write_all(batch);
        }
        while !batch.is_empty() {
            if stopping.load(Acquire) {
                let until = self
                    .deadline
                    .get_or_insert_with(|| Instant::now() + Duration::from_millis(500));
                if Instant::now() >= *until {
                    return Err(io::ErrorKind::TimedOut.into());
                }
            }
            let mut fd = libc::pollfd {
                fd: self.file.as_raw_fd(),
                events: libc::POLLOUT,
                revents: 0,
            };
            // safety: poll receives exactly one live, writable descriptor entry.
            match unsafe { libc::poll(&mut fd, 1, 25) } {
                0 => continue,
                -1 => {
                    let error = io::Error::last_os_error();
                    if error.kind() == io::ErrorKind::Interrupted {
                        continue;
                    }
                    return Err(error);
                }
                _ => {}
            }
            let written = if self.kind.is_fifo() {
                // Linux POLLOUT guarantees one free pipe slot for our sole writer.
                // a larger blocking write could wait forever after the poll.
                self.file.write(&batch[..batch.len().min(libc::PIPE_BUF)])
            } else {
                SockRef::from(&self.file)
                    .send_with_flags(batch, libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL)
            };
            match written {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(n) => batch = &batch[n..],
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::Interrupted | io::ErrorKind::WouldBlock
                    ) =>
                {
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }
}
