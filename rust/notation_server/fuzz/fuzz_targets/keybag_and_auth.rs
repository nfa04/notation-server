#![no_main]

use libfuzzer_sys::fuzz_target;
use notation_server::auth::{AuthKey, normalise_username};
use notation_server::ids::{DeviceToken, InviteToken};
use notation_server::routes::account::decode_keybag;

fuzz_target!(|data: &[u8]| {
    if let Ok(s) = std::str::from_utf8(data) {
        let _ = decode_keybag(s);
        let _ = AuthKey::parse(s);
        let _ = DeviceToken::parse(s);
        let _ = InviteToken::parse(s);
        let _ = normalise_username(s);
    }
});
