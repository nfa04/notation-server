#![no_main]

use libfuzzer_sys::fuzz_target;
use notation_server::worker::codec::parse_payload;

fuzz_target!(|data: &[u8]| {
    let _ = parse_payload(data);
});
