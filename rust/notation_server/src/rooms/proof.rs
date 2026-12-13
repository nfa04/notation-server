//! The proof of `/sync` rooms: the room is named after the first 16 bytes of the SHA-256 of an
//! Ed25519 public key, and a device proves it holds the matching private key by signing
//! `uninotes-sync-v1|<room>|<nonce>` with a nonce the server made for this connection. The server
//! learns that the device knows the profile's secret without seeing the secret.

use base64::Engine;
use base64::alphabet::STANDARD;
use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};
use ed25519_dalek::{Signature, VerifyingKey};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

use crate::ids::{hex, random_bytes};

/// Standard base64, with or without padding (the app sends it padded).
const B64: GeneralPurpose = GeneralPurpose::new(
    &STANDARD,
    GeneralPurposeConfig::new()
        .with_decode_padding_mode(DecodePaddingMode::Indifferent),
);

/// The room a public key names.
pub fn room_of(public_key: &[u8]) -> String {
    let digest = Sha256::digest(public_key);
    hex(&digest[..16])
}

/// The bytes a device signs for `room` and `nonce`.
pub fn challenge_text(room: &str, nonce: &str) -> String {
    format!("uninotes-sync-v1|{room}|{nonce}")
}

/// A fresh challenge: 32 hex digits of operating system randomness.
pub fn new_nonce() -> Option<String> {
    random_bytes::<16>().ok().map(|b| hex(&b))
}

/// Whether `frame` is a valid answer (`{"s":"auth","k":..,"g":..}`) to `nonce` for `room`.
pub fn verify_auth(frame: &str, room: &str, nonce: &str) -> bool {
    let Ok(value) = serde_json::from_str::<serde_json::Value>(frame) else {
        return false;
    };
    if value.get("s").and_then(|v| v.as_str()) != Some("auth") {
        return false;
    }
    let field = |name: &str| {
        value
            .get(name)
            .and_then(|v| v.as_str())
            .and_then(|t| B64.decode(t).ok())
    };
    let (Some(key), Some(sig)) = (field("k"), field("g")) else {
        return false;
    };
    let Ok(key) = <[u8; 32]>::try_from(key.as_slice()) else {
        return false;
    };
    let Ok(sig) = <[u8; 64]>::try_from(sig.as_slice()) else {
        return false;
    };
    if !bool::from(room_of(&key).as_bytes().ct_eq(room.as_bytes())) {
        return false;
    }
    let Ok(verifying) = VerifyingKey::from_bytes(&key) else {
        return false;
    };
    verifying
        .verify_strict(
            challenge_text(room, nonce).as_bytes(),
            &Signature::from_bytes(&sig),
        )
        .is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use ed25519_dalek::{Signer, SigningKey};

    fn device(seed: u8) -> (SigningKey, String) {
        let key = SigningKey::from_bytes(&[seed; 32]);
        let room = room_of(key.verifying_key().as_bytes());
        (key, room)
    }

    fn answer(key: &SigningKey, room: &str, nonce: &str) -> String {
        let sig = key.sign(challenge_text(room, nonce).as_bytes());
        serde_json::json!({
            "s": "auth",
            "k": B64.encode(key.verifying_key().as_bytes()),
            "g": B64.encode(sig.to_bytes()),
        })
        .to_string()
    }

    #[test]
    fn room_is_first_sixteen_bytes_of_the_hash() {
        let (key, room) = device(1);
        assert_eq!(room.len(), 32);
        let digest = Sha256::digest(key.verifying_key().as_bytes());
        assert_eq!(room, hex(&digest[..16]));
        assert!(super::super::valid_room(&room));
    }

    #[test]
    fn good_proof_is_accepted() {
        let (key, room) = device(2);
        assert!(verify_auth(&answer(&key, &room, "abc"), &room, "abc"));
    }

    #[test]
    fn unpadded_base64_is_accepted_too() {
        let (key, room) = device(2);
        let sig = key.sign(challenge_text(&room, "n").as_bytes());
        let plain = base64::engine::general_purpose::STANDARD_NO_PAD;
        let frame = serde_json::json!({
            "s": "auth",
            "k": plain.encode(key.verifying_key().as_bytes()),
            "g": plain.encode(sig.to_bytes()),
        })
        .to_string();
        assert!(verify_auth(&frame, &room, "n"));
    }

    #[test]
    fn wrong_nonce_room_or_key_is_refused() {
        let (key, room) = device(3);
        let (other, other_room) = device(4);
        let good = answer(&key, &room, "n1");
        assert!(!verify_auth(&good, &room, "n2"), "old proof, new nonce");
        assert!(!verify_auth(&good, &other_room, "n1"), "another room");
        // a valid signature of a key that does not name this room
        assert!(!verify_auth(&answer(&other, &room, "n1"), &room, "n1"));
        // right key, signature of something else
        let sig = key.sign(b"something else");
        let frame = serde_json::json!({
            "s": "auth",
            "k": B64.encode(key.verifying_key().as_bytes()),
            "g": B64.encode(sig.to_bytes()),
        })
        .to_string();
        assert!(!verify_auth(&frame, &room, "n1"));
    }

    #[test]
    fn malformed_frames_are_refused() {
        let (key, room) = device(5);
        for bad in [
            "",
            "ping",
            "{}",
            "[]",
            r#"{"s":"ready"}"#,
            r#"{"s":"auth"}"#,
            r#"{"s":"auth","k":"!!","g":"!!"}"#,
            r#"{"s":"auth","k":"AAAA","g":"AAAA"}"#,
            r#"{"s":"auth","k":1,"g":2}"#,
        ] {
            assert!(!verify_auth(bad, &room, "n"), "{bad}");
        }
        let good = answer(&key, &room, "n");
        assert!(!verify_auth(&good.replace("auth", "nope"), &room, "n"));
    }

    #[test]
    fn nonces_are_32_hex_and_differ() {
        let a = new_nonce().unwrap();
        let b = new_nonce().unwrap();
        assert!(super::super::valid_room(&a));
        assert_ne!(a, b);
    }
}
