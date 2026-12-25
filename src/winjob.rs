//! Windows process-tree containment with Job Objects.
//!
//! Each task runs in its own Job Object created with
//! `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`: when the last handle to the job is
//! closed, Windows terminates every process in it. The worker holds the only
//! handle, so the tree dies when the [`Job`] is dropped (timeout, abort,
//! lost connection) and also when the worker process itself dies, because
//! the kernel closes its handles.
//!
//! A child must be in the job before it can start a grandchild, otherwise
//! the grandchild escapes. The worker therefore spawns the shell with
//! `CREATE_SUSPENDED`, assigns it with [`Job::assign`], then calls
//! [`resume_process`]. Processes created by a process in a job join that job
//! automatically, and without `JOB_OBJECT_LIMIT_BREAKAWAY_OK` a descendant
//! cannot leave it with `CREATE_BREAKAWAY_FROM_JOB`.

use std::io;
use std::os::windows::io::RawHandle;

use windows_sys::Win32::Foundation::{CloseHandle, HANDLE, INVALID_HANDLE_VALUE};
use windows_sys::Win32::System::Diagnostics::ToolHelp::{
    CreateToolhelp32Snapshot, Thread32First, Thread32Next, TH32CS_SNAPTHREAD, THREADENTRY32,
};
use windows_sys::Win32::System::JobObjects::{
    AssignProcessToJobObject, CreateJobObjectW, JobObjectBasicAccountingInformation,
    JobObjectExtendedLimitInformation, QueryInformationJobObject, SetInformationJobObject,
    JOBOBJECT_BASIC_ACCOUNTING_INFORMATION, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
    JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
};
use windows_sys::Win32::System::Threading::{OpenThread, ResumeThread, THREAD_SUSPEND_RESUME};

/// `dwCreationFlags` value that starts a process with its primary thread
/// suspended.
pub(crate) const CREATE_SUSPENDED: u32 = windows_sys::Win32::System::Threading::CREATE_SUSPENDED;

/// An owned kernel handle, closed on drop.
struct OwnedHandle(HANDLE);

impl OwnedHandle {
    /// Takes ownership of a handle returned by a Win32 call, turning the
    /// failure values (null, and `INVALID_HANDLE_VALUE` for the APIs that use
    /// it) into the thread's last OS error.
    fn new(h: HANDLE) -> io::Result<Self> {
        if h.is_null() || h == INVALID_HANDLE_VALUE {
            Err(io::Error::last_os_error())
        } else {
            Ok(Self(h))
        }
    }
}

impl Drop for OwnedHandle {
    fn drop(&mut self) {
        // SAFETY: `self.0` is a valid handle owned exclusively by this value
        // (checked in `new`, never copied out), so it is closed exactly once.
        unsafe {
            CloseHandle(self.0);
        }
    }
}

// SAFETY: a kernel handle is a process-wide index, not thread-affine; any
// thread may use or close it. `OwnedHandle` exposes no shared mutation.
unsafe impl Send for OwnedHandle {}
// SAFETY: as above; `&OwnedHandle` only allows passing the handle to
// thread-safe kernel calls.
unsafe impl Sync for OwnedHandle {}

/// A Job Object that kills every process assigned to it (and their
/// descendants) when dropped.
pub(crate) struct Job(OwnedHandle);

impl Job {
    /// Creates an anonymous job with `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`.
    pub(crate) fn new() -> io::Result<Self> {
        // SAFETY: null security attributes and a null name are documented
        // as valid (default security, unnamed job). The result is checked.
        let job = Job(OwnedHandle::new(unsafe {
            CreateJobObjectW(std::ptr::null(), std::ptr::null())
        })?);
        job.set_limit_flags(JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE)?;
        Ok(job)
    }

    fn set_limit_flags(&self, flags: u32) -> io::Result<()> {
        let mut info = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
        info.BasicLimitInformation.LimitFlags = flags;
        // SAFETY: `self.0` is a live job handle with JOB_OBJECT_SET_ATTRIBUTES
        // (we created it with full access). `info` is a properly initialised
        // JOBOBJECT_EXTENDED_LIMIT_INFORMATION, which is exactly what
        // `JobObjectExtendedLimitInformation` expects, and the length passed
        // is its size. The pointer is only read during the call.
        let ok = unsafe {
            SetInformationJobObject(
                self.0 .0,
                JobObjectExtendedLimitInformation,
                (&info as *const JOBOBJECT_EXTENDED_LIMIT_INFORMATION).cast(),
                std::mem::size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
            )
        };
        if ok == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    /// What all processes that were ever in the job used, counted by the
    /// system: CPU time, and the most memory committed at one time.
    pub(crate) fn usage(&self) -> Option<crate::protocol::TaskUsage> {
        /// # Safety
        /// `T` must be the plain-data struct that `class` returns.
        unsafe fn query<T: Default>(job: HANDLE, class: i32) -> Option<T> {
            let mut info = T::default();
            // SAFETY: `info` is writable and as long as stated; a null
            // return length is documented as valid.
            let ok = unsafe {
                QueryInformationJobObject(
                    job,
                    class,
                    (&mut info as *mut T).cast(),
                    std::mem::size_of::<T>() as u32,
                    std::ptr::null_mut(),
                )
            };
            (ok != 0).then_some(info)
        }
        // SAFETY: each class is paired with the struct documented for it.
        let (cpu, mem) = unsafe {
            (
                query::<JOBOBJECT_BASIC_ACCOUNTING_INFORMATION>(
                    self.0 .0,
                    JobObjectBasicAccountingInformation,
                ),
                query::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>(
                    self.0 .0,
                    JobObjectExtendedLimitInformation,
                ),
            )
        };
        // In units of 100 ns.
        let ms = |t: i64| u64::try_from(t).unwrap_or(0) / 10_000;
        let usage = crate::protocol::TaskUsage {
            cpu_ms: cpu.map(|c| ms(c.TotalUserTime.saturating_add(c.TotalKernelTime))),
            peak_mem_mb: mem
                .map(|m| crate::usage::mib(m.PeakJobMemoryUsed as u64))
                .filter(|&m| m > 0),
        };
        (usage.cpu_ms.is_some() || usage.peak_mem_mb.is_some()).then_some(usage)
    }

    /// Puts a process (and every process it creates from now on) in the job.
    ///
    /// `process` must be a live process handle with `PROCESS_SET_QUOTA` and
    /// `PROCESS_TERMINATE` access, such as the handle `CreateProcess` returns
    /// (full access) that `tokio::process::Child::raw_handle` exposes.
    pub(crate) fn assign(&self, process: RawHandle) -> io::Result<()> {
        // SAFETY: both handles are live for the duration of the call: the
        // job is owned by `self`, the process handle is borrowed from a
        // `Child` the caller still holds. The call does not retain either.
        let ok = unsafe { AssignProcessToJobObject(self.0 .0, process as HANDLE) };
        if ok == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    /// Closes the job *without* killing the processes still in it.
    ///
    /// Used after a task exited normally, so that background processes it
    /// deliberately left running survive, exactly as they do on Unix where
    /// the process-group guard is disarmed. If clearing the kill-on-close
    /// flag fails the job is closed anyway, which kills the leftovers: the
    /// safe direction.
    pub(crate) fn release(self) {
        if let Err(e) = self.set_limit_flags(0) {
            tracing::debug!("could not clear kill-on-close, leftovers will be killed: {e}");
        }
    }
}

/// Resumes every thread of a process created with `CREATE_SUSPENDED`.
///
/// std and tokio do not expose the primary thread handle that
/// `CreateProcess` returns, so the thread is found by id with a documented
/// Toolhelp32 snapshot. A process created suspended has exactly one thread
/// (the loader has not run, so no thread-pool threads exist yet), so this
/// resumes exactly the primary thread. The caller keeps the process handle
/// open, which prevents the pid from being reused meanwhile.
///
/// Fails if no thread of `pid` could be found or resumed, in which case the
/// process is still suspended and the caller must kill it.
pub(crate) fn resume_process(pid: u32) -> io::Result<()> {
    // SAFETY: TH32CS_SNAPTHREAD takes no process id (0 is ignored) and
    // returns INVALID_HANDLE_VALUE on failure, which `OwnedHandle::new`
    // rejects.
    let snap = OwnedHandle::new(unsafe { CreateToolhelp32Snapshot(TH32CS_SNAPTHREAD, 0) })?;
    let mut entry = THREADENTRY32 {
        dwSize: std::mem::size_of::<THREADENTRY32>() as u32,
        ..Default::default()
    };
    let mut resumed = 0usize;
    // SAFETY: `snap` is a live snapshot handle and `entry` is a writable
    // THREADENTRY32 whose `dwSize` is set, as Thread32First requires.
    let mut more = unsafe { Thread32First(snap.0, &mut entry) } != 0;
    while more {
        if entry.th32OwnerProcessID == pid {
            // SAFETY: OpenThread only reads its arguments; the result is
            // checked by `OwnedHandle::new` and closed on drop.
            let thread = OwnedHandle::new(unsafe {
                OpenThread(THREAD_SUSPEND_RESUME, 0, entry.th32ThreadID)
            })?;
            // SAFETY: `thread` is a live handle opened with
            // THREAD_SUSPEND_RESUME, the access ResumeThread needs.
            if unsafe { ResumeThread(thread.0) } == u32::MAX {
                return Err(io::Error::last_os_error());
            }
            resumed += 1;
        }
        // SAFETY: as for Thread32First; `entry.dwSize` is preserved.
        more = unsafe { Thread32Next(snap.0, &mut entry) } != 0;
    }
    if resumed == 0 {
        return Err(io::Error::other(format!(
            "no thread of process {pid} found to resume"
        )));
    }
    Ok(())
}
