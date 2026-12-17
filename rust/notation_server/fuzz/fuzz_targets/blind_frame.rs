#![no_main]

use libfuzzer_sys::fuzz_target;
use notation_server::blind::codec::{decode_client, decode_raw, valid_peer_id};

fuzz_target!(|data: &[u8]| {
    let _ = decode_raw(data);
    let _ = decode_client(data);
    if let Ok(s) = std::str::from_utf8(data) {
        let _ = valid_peer_id(s);
    }
});
