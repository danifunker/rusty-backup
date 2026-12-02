//! A writable image open is held daemon-wide (RMT-013): another connection is refused, the
//! holder may reopen it, and the hold goes with the holder's connection.

use std::net::TcpListener;

use rusty_backup::remote::{serve_on, RemoteSession};

#[test]
fn a_writable_open_is_held_until_its_connection_lets_go() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    std::fs::write(root.join("disk.img"), vec![0u8; 64 * 1024]).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    std::thread::spawn(move || {
        let _ = serve_on(listener, root, None, true);
    });

    let mut a = RemoteSession::connect(&addr).unwrap();
    let (h1, _) = a.open_block_rw("/disk.img").unwrap();
    // The holder may open its own target again (a client that skipped a close).
    let (h2, _) = a.open_block_rw("disk.img").unwrap();

    // Another connection is refused, under either spelling.
    let mut b = RemoteSession::connect(&addr).unwrap();
    let err = b.open_block_rw("/./disk.img").unwrap_err();
    assert!(format!("{err:#}").contains("open for writing"), "{err:#}");
    // Reading is still allowed.
    b.open_block("/disk.img").unwrap();

    // Once every hold is closed, the other connection gets it.
    a.close_block(h1).unwrap();
    assert!(
        b.open_block_rw("/disk.img").is_err(),
        "one hold is still open"
    );
    a.close_block(h2).unwrap();
    b.open_block_rw("/disk.img").unwrap();

    // A dropped connection lets go too.
    drop(b);
    let mut c = RemoteSession::connect(&addr).unwrap();
    let start = std::time::Instant::now();
    loop {
        match c.open_block_rw("/disk.img") {
            Ok(_) => break,
            Err(_) if start.elapsed() < std::time::Duration::from_secs(10) => {
                std::thread::sleep(std::time::Duration::from_millis(50))
            }
            Err(e) => panic!("the dropped connection still holds it: {e:#}"),
        }
    }
}
