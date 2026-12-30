//! Keeps keys typed ahead (while R runs, or before the first prompt) as the
//! keys they were.
//!
//! Reedline puts the terminal in raw mode only while it reads a line, and
//! restores the mode it found when it returns. In the terminal's usual cooked
//! mode, keys typed meanwhile pass through the line discipline: it echoes them
//! into R's output (ESC as `^[`) and turns CR into LF. Reedline then reads
//! Enter as Ctrl-J, and Shift-Enter (ESC CR, as VS Code sends it) as
//! Ctrl-Alt-J, which inserts a `j`. So for the whole interactive session the
//! terminal's input is kept as raw mode has it: no line editing, no echo, no
//! CR translation. Output processing and Ctrl-C's SIGINT are left alone, so
//! R's output and interrupts work as before. (Windows consoles deliver keys
//! typed ahead as key events, unchanged.)

use std::sync::Mutex;

/// Saved terminal state for the active session, so termination handlers that
/// call `std::process::exit` (bypassing `Drop`) can still restore the terminal.
static SAVED: Mutex<Option<(libc::c_int, libc::termios)>> = Mutex::new(None);

/// Restores the terminal's mode when dropped.
pub struct Typeahead {
    fd: libc::c_int,
    original: libc::termios,
}

impl Typeahead {
    /// None if stdin is not a terminal (or its mode can't be changed).
    pub fn keep() -> Option<Self> {
        Self::keep_fd(libc::STDIN_FILENO)
    }

    fn keep_fd(fd: libc::c_int) -> Option<Self> {
        // SAFETY: tcgetattr and tcsetattr only read and write the termios
        // struct passed to them; `fd` stays open while this guard lives.
        unsafe {
            let mut original: libc::termios = std::mem::zeroed();
            if libc::tcgetattr(fd, &mut original) != 0 {
                return None;
            }
            let mut mode = original;
            input_as_raw(&mut mode);
            if libc::tcsetattr(fd, libc::TCSANOW, &mode) != 0 {
                return None;
            }
            *SAVED.lock().unwrap_or_else(|e| e.into_inner()) = Some((fd, original));
            Some(Self { fd, original })
        }
    }
}

impl Drop for Typeahead {
    fn drop(&mut self) {
        let mut saved = SAVED.lock().unwrap_or_else(|e| e.into_inner());
        if saved.as_ref().is_some_and(|(fd, _)| *fd == self.fd) {
            *saved = None;
        }
        drop(saved);
        // SAFETY: as in `keep_fd`.
        unsafe {
            libc::tcsetattr(self.fd, libc::TCSANOW, &self.original);
        }
    }
}

/// Restores the terminal attributes saved by [`Typeahead::keep`], if active.
/// Intended for termination handlers that exit the process without running `Drop`.
pub fn restore_saved() {
    let saved = *SAVED.lock().unwrap_or_else(|e| e.into_inner());
    if let Some((fd, original)) = saved {
        // SAFETY: `original` came from `tcgetattr(fd, ...)`.
        unsafe {
            libc::tcsetattr(fd, libc::TCSANOW, &original);
        }
    }
}

/// Restores the saved terminal state on SIGTERM or SIGHUP when no spawned-kernel
/// termination thread is installed (attached sessions).
pub fn restore_on_termination() -> anyhow::Result<()> {
    use signal_hook::consts::{SIGHUP, SIGTERM};
    let mut signals = signal_hook::iterator::Signals::new([SIGTERM, SIGHUP])?;
    std::thread::Builder::new().name("terminal-restore".into()).spawn(move || {
        if let Some(signal) = signals.forever().next() {
            restore_saved();
            std::process::exit(128 + signal);
        }
    })?;
    Ok(())
}

/// The input half of raw mode: bytes arrive one at a time, unechoed and
/// untranslated. Signals (ISIG) and output processing (OPOST) stay on.
fn input_as_raw(mode: &mut libc::termios) {
    mode.c_lflag &= !(libc::ICANON | libc::ECHO | libc::IEXTEN);
    mode.c_iflag &= !(libc::ICRNL | libc::INLCR | libc::IGNCR);
    mode.c_cc[libc::VMIN] = 1;
    mode.c_cc[libc::VTIME] = 0;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn input_is_raw_but_signals_and_output_processing_stay() {
        // SAFETY: an all-zero termios is a valid value.
        let mut mode: libc::termios = unsafe { std::mem::zeroed() };
        mode.c_lflag = libc::ICANON | libc::ECHO | libc::IEXTEN | libc::ISIG;
        mode.c_iflag = libc::ICRNL | libc::IXON;
        mode.c_oflag = libc::OPOST | libc::ONLCR;
        input_as_raw(&mut mode);
        assert_eq!(mode.c_lflag, libc::ISIG);
        assert_eq!(mode.c_iflag, libc::IXON);
        assert_eq!(mode.c_oflag, libc::OPOST | libc::ONLCR);
        assert_eq!((mode.c_cc[libc::VMIN], mode.c_cc[libc::VTIME]), (1, 0));
    }

    #[test]
    fn restore_saved_restores_pty_termios_without_drop() {
        // SAFETY: POSIX PTY setup and termios ioctls on fds owned by this test.
        unsafe {
            let master = libc::posix_openpt(libc::O_RDWR | libc::O_NOCTTY);
            assert!(master >= 0, "posix_openpt failed");
            assert_eq!(libc::grantpt(master), 0);
            assert_eq!(libc::unlockpt(master), 0);
            let name = libc::ptsname(master);
            assert!(!name.is_null());
            let slave = libc::open(name, libc::O_RDWR | libc::O_NOCTTY);
            assert!(slave >= 0, "open slave pty failed");

            let mut before: libc::termios = std::mem::zeroed();
            assert_eq!(libc::tcgetattr(slave, &mut before), 0);
            // Ensure ECHO and ICANON start enabled so we observe them toggle.
            before.c_lflag |= libc::ECHO | libc::ICANON;
            assert_eq!(libc::tcsetattr(slave, libc::TCSANOW, &before), 0);
            assert_eq!(libc::tcgetattr(slave, &mut before), 0);

            let guard = Typeahead::keep_fd(slave).expect("Typeahead::keep_fd should succeed on PTY");
            let mut during: libc::termios = std::mem::zeroed();
            assert_eq!(libc::tcgetattr(slave, &mut during), 0);
            assert_eq!(during.c_lflag & (libc::ECHO | libc::ICANON), 0);

            // Simulate process::exit bypassing Drop: restore via the saved state.
            restore_saved();
            std::mem::forget(guard);
            *SAVED.lock().unwrap_or_else(|e| e.into_inner()) = None;

            let mut after: libc::termios = std::mem::zeroed();
            assert_eq!(libc::tcgetattr(slave, &mut after), 0);
            assert_eq!(after.c_lflag, before.c_lflag);
            assert_eq!(after.c_iflag, before.c_iflag);
            assert_eq!(after.c_oflag, before.c_oflag);

            libc::close(slave);
            libc::close(master);
        }
    }
}
