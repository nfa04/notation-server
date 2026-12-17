//! The sign-in vectors the Dart app generated (`rust/vectors/server_auth_vectors.json`): this checks
//! that an independent Argon2id / HKDF / XChaCha20-Poly1305 implementation gets the same bytes, so
//! the app and the server agree on the wire format.

use argon2::{Algorithm, Argon2, Params, Version};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{XChaCha20Poly1305, XNonce};
use hkdf::Hkdf;
use sha2::{Digest, Sha256};

fn unhex(v: &serde_json::Value) -> Vec<u8> {
    hex::decode(v.as_str().expect("string")).expect("hex")
}

#[test]
fn the_apps_sign_in_vectors_hold() {
    let text = include_str!("../../vectors/server_auth_vectors.json");
    let doc: serde_json::Value = serde_json::from_str(text).expect("json");
    let a = &doc["argon2id"];
    let params = Params::new(
        a["memory_kib"].as_u64().expect("m") as u32,
        a["iterations"].as_u64().expect("t") as u32,
        a["parallelism"].as_u64().expect("p") as u32,
        Some(a["hash_length"].as_u64().expect("len") as usize),
    )
    .expect("params");
    let argon = Argon2::new(Algorithm::Argon2id, Version::V0x13, params);
    let cases = doc["cases"].as_array().expect("cases");
    assert!(cases.len() >= 3);
    for case in cases {
        let name = case["name"].as_str().expect("name");
        let address = case["address_normalised"].as_str().expect("address");
        let user = case["username_normalised"].as_str().expect("user");
        let mut h = Sha256::new();
        if let Some(kdf_salt) = case["kdf_salt"].as_str() {
            h.update(b"notation-server salt v2\n");
            h.update(kdf_salt.as_bytes());
        } else {
            h.update(b"notation-server salt v1\n");
            h.update(address.as_bytes());
        }
        h.update(b"\n");
        h.update(user.as_bytes());
        let salt = h.finalize();
        assert_eq!(salt.as_slice(), unhex(&case["salt_hex"]), "{name}: salt");

        let password = unhex(&case["input"]["password_utf8_hex"]);
        let mut out = [0u8; 32];
        argon
            .hash_password_into(&password, &salt, &mut out)
            .expect("argon2");
        assert_eq!(
            out.as_slice(),
            unhex(&case["argon2id_hex"]),
            "{name}: argon2id"
        );

        let hk = Hkdf::<Sha256>::new(None, &out);
        let mut auth = [0u8; 32];
        hk.expand(b"notation-server auth v1", &mut auth)
            .expect("hkdf");
        assert_eq!(
            URL_SAFE_NO_PAD.encode(auth),
            case["auth_key"].as_str().expect("k"),
            "{name}"
        );
        let mut bag = [0u8; 32];
        hk.expand(b"notation-server keybag v1", &mut bag)
            .expect("hkdf");
        assert_eq!(
            bag.as_slice(),
            unhex(&case["keybag_key_hex"]),
            "{name}: keybag key"
        );

        let kb = &case["keybag"];
        let sealed = URL_SAFE_NO_PAD
            .decode(kb["sealed_b64url"].as_str().expect("s"))
            .expect("b64");
        let nonce = unhex(&kb["nonce_hex"]);
        assert_eq!(
            &sealed[..24],
            nonce.as_slice(),
            "{name}: nonce leads the sealed bytes"
        );
        let cipher = XChaCha20Poly1305::new(&bag.into());
        let plain = cipher
            .decrypt(
                XNonce::from_slice(&sealed[..24]),
                Payload {
                    msg: &sealed[24..],
                    aad: kb["aad"].as_str().expect("aad").as_bytes(),
                },
            )
            .expect("the keybag opens");
        assert_eq!(
            plain,
            kb["plain_json"].as_str().expect("json").as_bytes(),
            "{name}"
        );
    }
}
