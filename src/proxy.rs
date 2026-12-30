//! `better --lsp-stdio -f kernel.json`: bridges an editor's stdio LSP client
//! to the LSP server of a running ark kernel. Lets the VS Code extension talk
//! to ark's live-session LSP without needing a ZeroMQ client of its own.

use std::io::{Read, Write};
use std::net::{Shutdown, TcpStream};
use std::time::Duration;

use anyhow::{Context, Result};

use crate::jupyter::{comm_target, CommGuard, ConnectionInfo, KernelClient};

fn connect_lsp<'a>(client: &'a KernelClient, timeout: Duration) -> Result<(CommGuard<'a>, TcpStream)> {
    let (comm_id, port) = client.start_server_comm(comm_target::LSP, timeout, || None, |_| {})?;
    let comm = CommGuard::new(client, comm_id);
    let tcp = TcpStream::connect(("127.0.0.1", port)).context("connecting to ark LSP")?;
    Ok((comm, tcp))
}

pub fn run(info: &ConnectionInfo) -> Result<()> {
    let client = KernelClient::connect(info)?;
    // Longer than the REPL's 60 s and 15 s: the proxy starts while the kernel is still booting.
    client.wait_ready(Some(Duration::from_secs(120)), || None, |_| {})?;
    let (_comm, tcp) = connect_lsp(&client, Duration::from_secs(30))?;

    let mut to_server = tcp.try_clone()?;
    std::thread::spawn(move || {
        let _ = std::io::copy(&mut std::io::stdin().lock(), &mut to_server);
        let _ = to_server.shutdown(Shutdown::Write);
    });

    // Stdout is line-buffered and LSP bodies don't end in newlines, so flush
    // every chunk explicitly.
    let mut from_server = tcp;
    let mut stdout = std::io::stdout().lock();
    let mut buf = [0u8; 64 * 1024];
    let copied: Result<()> = (|| {
        loop {
            let n = from_server.read(&mut buf)?;
            if n == 0 {
                return Ok(());
            }
            stdout.write_all(&buf[..n])?;
            stdout.flush()?;
        }
    })();
    // `_comm` drops before `client`, closing our lsp comm while the ZeroMQ
    // sockets are still open (ark runs a server thread per comm, and the
    // language client restarts this bridge often).
    copied
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::jupyter::tests::{fake_sockets, message, recv_shell};
    use serde_json::json;

    #[test]
    fn failed_tcp_connect_closes_the_opened_lsp_comm() {
        // Bind and drop immediately so nothing listens on `dead_port`.
        let dead_port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let (ctx, shell, iopub, info) = fake_sockets();
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ctx = ctx;
            let (open_type, open_content) = recv_shell(&shell, 5000).expect("comm_open");
            assert_eq!(open_type, "comm_open");
            let comm_id = open_content["comm_id"].as_str().unwrap().to_string();
            let started = message(
                "comm_msg",
                json!({ "comm_id": comm_id, "data": { "method": "server_started", "params": { "port": dead_port } } }),
            );
            let mut close = None;
            for _ in 0..250 {
                if iopub.send_multipart(started.clone(), 0).is_err() {
                    break;
                }
                if let Some(msg) = recv_shell(&shell, 20) {
                    close = Some(msg);
                    break;
                }
            }
            let _ = tx.send((comm_id, close));
        });

        let client = KernelClient::connect(&info).unwrap();
        let err = connect_lsp(&client, Duration::from_secs(5)).unwrap_err();
        assert!(format!("{err:#}").contains("connecting to ark LSP"), "{err:#}");

        let (opened_id, close) = rx.recv_timeout(Duration::from_secs(5)).expect("kernel finished");
        let (close_type, close_content) = close.expect("comm_close after TCP connect failure");
        assert_eq!(close_type, "comm_close");
        assert_eq!(close_content["comm_id"].as_str(), Some(opened_id.as_str()));
    }
}
