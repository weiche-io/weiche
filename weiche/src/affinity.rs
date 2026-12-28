//! read and set Linux thread affinity within the process's initial CPU mask.
use anyhow::Context;
use std::{collections::HashSet, fs, io};

/// kernel affinity bitmap, stored in native words for the libc affinity calls.
#[derive(Clone)]
pub struct Affinity(Vec<libc::c_ulong>);

/// number of CPU IDs represented by one word in the bitmap.
const WORD_BITS: usize = libc::c_ulong::BITS as usize;

impl Affinity {
    /// capture the current thread's allowed CPU mask, including its cpuset limits.
    pub fn current() -> io::Result<Self> {
        let mut words =
            vec![0; size_of::<libc::cpu_set_t>() / size_of::<libc::c_ulong>()];
        loop {
            // safety: words is aligned and holds the entire writable mask passed to libc.
            let result = unsafe {
                libc::sched_getaffinity(
                    0,
                    size_of_val(words.as_slice()),
                    words.as_mut_ptr().cast(),
                )
            };
            if result == 0 {
                return Ok(Self(words));
            }
            let error = io::Error::last_os_error();
            // Linux reports EINVAL when its mask exceeds the supplied size.
            if error.raw_os_error() != Some(libc::EINVAL) {
                return Err(error);
            }
            words.resize(words.len() * 2, 0);
        }
    }

    /// enumerate actual logical CPU IDs in ascending order, including sparse masks.
    fn cpus(&self) -> impl Iterator<Item = usize> + '_ {
        (0..self.0.len() * WORD_BITS)
            .filter(|&cpu| self.0[cpu / WORD_BITS] & (1 << (cpu % WORD_BITS)) != 0)
    }

    /// use one allowed thread per physical core before its SMT siblings.
    pub fn worker_order(&self) -> Vec<usize> {
        let mut cores = HashSet::new();
        let (mut first, siblings): (Vec<_>, Vec<_>) = self.cpus().partition(|cpu| {
            // Linux reports the same list for all threads on one core. use it
            // only as an identity: some listed CPUs may be outside our cpuset.
            let path =
                format!("/sys/devices/system/cpu/cpu{cpu}/topology/core_cpus_list");
            match fs::read_to_string(path) {
                Ok(group) => cores.insert(group),
                // preserve CPU order when the container hides the topology.
                Err(_) => true,
            }
        });
        first.extend(siblings);
        first
    }

    /// apply the mask to the calling thread only.
    pub fn apply(&self) -> io::Result<()> {
        // safety: the immutable bitmap is aligned and valid for the supplied size.
        let result = unsafe {
            libc::sched_setaffinity(
                0,
                size_of_val(self.0.as_slice()),
                self.0.as_ptr().cast(),
            )
        };
        if result == 0 { Ok(()) } else { Err(io::Error::last_os_error()) }
    }
}

/// pin the calling thread to one allowed logical CPU.
pub fn pin(cpu: usize) -> anyhow::Result<()> {
    let mut words = vec![0; cpu / WORD_BITS + 1];
    words[cpu / WORD_BITS] = 1 << (cpu % WORD_BITS);
    Affinity(words)
        .apply()
        .with_context(|| format!("pin thread to CPU {cpu}"))
}
