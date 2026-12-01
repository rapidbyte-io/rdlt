use std::time::Duration;

use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

use super::{Control, PIPE, READ, carry};
use crate::rng::SplitMix64;

#[tokio::test(start_paused = true)]
async fn a_stalled_process_reads_nothing_written_to_it_and_carries_it_all_once_it_goes_on() {
    let control = Control::default();
    control.stall(true);
    let (mut host, from) = tokio::io::duplex(PIPE);
    let (to, mut served) = tokio::io::duplex(PIPE);
    let carrying = carry(from, to, &control, SplitMix64::new(1));
    tokio::pin!(carrying);
    let written = vec![7; READ];
    let mut taken = 0;
    // The host writes until a write waits a second.
    loop {
        tokio::select! {
            biased;
            () = &mut carrying => panic!("the carry ended while the host's end was open"),
            wrote = host.write(&written) => taken += wrote.expect("the socket is open"),
            () = tokio::time::sleep(Duration::from_secs(1)) => break,
        }
    }
    assert!(
        taken <= PIPE,
        "a stalled process took {taken} bytes, past the {PIPE} its socket holds"
    );
    control.stall(false);
    drop(host);
    let mut carried = Vec::new();
    let ((), read) = tokio::join!(&mut carrying, served.read_to_end(&mut carried));
    read.expect("the socket carries what was written");
    assert_eq!(carried.len(), taken);
}
