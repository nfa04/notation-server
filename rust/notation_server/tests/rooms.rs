//! Tests of the sync and live rooms that need no database: the room endpoints are mounted
//! without the token check (the real router's token check is tested in `api.rs`). Connections go
//! over in-memory pipes, so no server is started and no port is opened.

mod common;

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use axum::Router;
use axum::extract::ws::WebSocketUpgrade;
use axum::extract::{Path, State};
use axum::http::HeaderMap;
use axum::response::Response;
use axum::routing::get;
use common::{
    Client, Device, WAIT, close_code, join_sync, next_text, open, read_challenge, send_text,
    text_within,
};
use futures_util::SinkExt;
use notation_server::app::AppState;
use notation_server::ids::{AccountId, DeviceId};
use notation_server::revocation::Revocations;
use notation_server::rooms::ws::{Kind, open as admit};
use notation_server::rooms::{Limits, Rooms};
use tokio_tungstenite::tungstenite::Message;

/// The account of a request is named in the `x-account` header (a number).
fn account_of(headers: &HeaderMap) -> AccountId {
    let n = headers
        .get("x-account")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u128>().ok())
        .unwrap_or(1);
    AccountId::from_uuid(uuid::Uuid::from_u128(n))
}

/// The revocations the test routes watch (tests fire them by account or device number).
fn revocations() -> &'static Revocations {
    static R: OnceLock<Revocations> = OnceLock::new();
    R.get_or_init(Revocations::new)
}

/// The device of a request is named in the `x-device` header (a number; 1 when absent).
fn device_of(headers: &HeaderMap) -> DeviceId {
    let n = headers
        .get("x-device")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u128>().ok())
        .unwrap_or(1);
    DeviceId::from_uuid(uuid::Uuid::from_u128(n))
}

async fn sync_route(
    State(rooms): State<Arc<Rooms>>,
    Path(room): Path<String>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    let account = account_of(&headers);
    let watch = revocations().watch(account, device_of(&headers));
    admit(&rooms, Kind::Sync, ws, &room, account, watch, None)
}

async fn live_route(
    State(rooms): State<Arc<Rooms>>,
    Path(room): Path<String>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    let account = account_of(&headers);
    let watch = revocations().watch(account, device_of(&headers));
    admit(&rooms, Kind::Live, ws, &room, account, watch, None)
}

fn bare(rooms: &Arc<Rooms>) -> Router {
    Router::new()
        .route("/sync/{room}", get(sync_route))
        .route("/live/{room}", get(live_route))
        .with_state(Arc::clone(rooms))
}

fn rooms_with(tweak: impl FnOnce(&mut Limits)) -> Arc<Rooms> {
    let mut limits = Limits::default();
    tweak(&mut limits);
    Rooms::new(limits)
}

/// Waits until `check` holds (the server side notices a closed connection a moment later).
async fn eventually(check: impl Fn() -> bool) -> bool {
    let end = tokio::time::Instant::now() + WAIT;
    while tokio::time::Instant::now() < end {
        if check() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    check()
}

const ROOM: &str = "00112233445566778899aabbccddeeff";

async fn live(router: &Router, room: &str) -> Client {
    open(router, &format!("/live/{room}"), &[], &[])
        .await
        .expect("upgrade")
        .0
}

// ---- /sync: the proof ----------------------------------------------------------------------

#[tokio::test]
async fn a_good_proof_is_answered_with_ready() {
    let rooms = rooms_with(|_| {});
    let router = bare(&rooms);
    let device = Device::new(1);
    let _c = join_sync(&router, "", &device, &[]).await;
    assert_eq!(rooms.sync.peer_count(&device.room), 1);
}

#[tokio::test]
async fn a_wrong_proof_is_refused_with_1008() {
    let rooms = rooms_with(|_| {});
    let router = bare(&rooms);
    let device = Device::new(1);
    let stranger = Device::new(2);
    let path = format!("/sync/{}", device.room);

    // a signature of a key that does not name the room
    let (mut c, _) = open(&router, &path, &[], &[]).await.expect("upgrade");
    let nonce = read_challenge(&mut c).await;
    send_text(&mut c, &stranger.answer(&device.room, &nonce)).await;
    assert_eq!(close_code(&mut c).await, 1008);

    // the right key, but an answer to another nonce (an old proof is worthless)
    let (mut c, _) = open(&router, &path, &[], &[]).await.expect("upgrade");
    let _nonce = read_challenge(&mut c).await;
    let old = device.answer(&device.room, "0123456789abcdef0123456789abcdef");
    send_text(&mut c, &old).await;
    assert_eq!(close_code(&mut c).await, 1008);

    // not a proof at all
    let (mut c, _) = open(&router, &path, &[], &[]).await.expect("upgrade");
    let _nonce = read_challenge(&mut c).await;
    send_text(&mut c, "hello").await;
    assert_eq!(close_code(&mut c).await, 1008);

    assert!(eventually(|| rooms.sync.room_count() == 0).await);
}

#[tokio::test]
async fn a_proof_for_another_room_is_refused() {
    let rooms = rooms_with(|_| {});
    let router = bare(&rooms);
    let device = Device::new(1);
    let other = Device::new(2);
    // device 1's valid proof, presented in the room of device 2
    let (mut c, _) = open(&router, &format!("/sync/{}", other.room), &[], &[])
        .await
        .expect("upgrade");
    let nonce = read_challenge(&mut c).await;
    send_text(&mut c, &device.answer(&device.room, &nonce)).await;
    assert_eq!(close_code(&mut c).await, 1008);
}

#[tokio::test]
async fn no_proof_in_time_closes_with_1008() {
    let rooms = rooms_with(|l| l.auth_timeout = Duration::from_millis(200));
    let router = bare(&rooms);
    let (mut c, _) = open(&router, &format!("/sync/{ROOM}"), &[], &[])
        .await
        .expect("upgrade");
    let _nonce = read_challenge(&mut c).await;
    assert_eq!(close_code(&mut c).await, 1008);
}

#[tokio::test]
async fn sync_room_revocation_during_challenge_wait_closes_immediately() {
    let rooms = rooms_with(|l| l.auth_timeout = Duration::from_secs(30));
    let router = bare(&rooms);
    let headers = [("x-account", "51"), ("x-device", "511")];
    let (mut c, _) = open(&router, &format!("/sync/{ROOM}"), &headers, &[])
        .await
        .expect("upgrade");
    let _nonce = read_challenge(&mut c).await;
    revocations().device(uuid::Uuid::from_u128(511));
    let code = tokio::time::timeout(Duration::from_secs(1), close_code(&mut c))
        .await
        .expect("prompt close");
    assert_eq!(code, 1008);
}

#[tokio::test]
async fn every_connection_gets_its_own_nonce() {
    let rooms = rooms_with(|_| {});
    let router = bare(&rooms);
    let path = format!("/sync/{ROOM}");
    let (mut a, _) = open(&router, &path, &[], &[]).await.expect("upgrade");
    let (mut b, _) = open(&router, &path, &[], &[]).await.expect("upgrade");
    let (na, nb) = (read_challenge(&mut a).await, read_challenge(&mut b).await);
    assert_eq!(na.len(), 32);
    assert_ne!(na, nb);
}

// ---- /sync: relaying -----------------------------------------------------------------------

#[tokio::test]
async fn frames_go_to_the_other_devices_and_never_back() {
    let rooms = rooms_with(|_| {});
    let router = bare(&rooms);
    let device = Device::new(3);
    let mut a = join_sync(&router, "", &device, &[]).await;
    let mut b = join_sync(&router, "", &device, &[]).await;
    let mut c = join_sync(&router, "", &device, &[]).await;
    send_text(&mut a, r#"{"p":"sealed"}"#).await;
    assert_eq!(
        next_text(&mut b).await.as_deref(),
        Some(r#"{"p":"sealed"}"#)
    );
    assert_eq!(
        next_text(&mut c).await.as_deref(),
        Some(r#"{"p":"sealed"}"#)
    );
    send_text(&mut b, "second").await;
    assert_eq!(next_text(&mut a).await.as_deref(), Some("second"));
    assert_eq!(next_text(&mut c).await.as_deref(), Some("second"));
    // a got "second" but never its own first frame: nothing else is waiting for it
    assert_eq!(text_within(&mut a, Duration::from_millis(200)).await, None);
    assert_eq!(text_within(&mut b, Duration::from_millis(200)).await, None);
}

#[tokio::test]
async fn ping_is_answered_and_not_relayed_and_ice_gets_no_relay() {
    let rooms = rooms_with(|_| {});
    let router = bare(&rooms);
    let device = Device::new(3);
    let mut a = join_sync(&router, "", &device, &[]).await;
    let mut b = join_sync(&router, "", &device, &[]).await;
    send_text(&mut a, "ping").await;
    assert_eq!(next_text(&mut a).await.as_deref(), Some("pong"));
    send_text(&mut a, r#"{"s":"ice"}"#).await;
    assert_eq!(
        next_text(&mut a).await.as_deref(),
        Some(r#"{"s":"ice","none":"unconfigured"}"#)
    );
    assert_eq!(text_within(&mut b, Duration::from_millis(200)).await, None);
}

#[tokio::test]
async fn devices_still_proving_neither_hear_nor_are_heard() {
    let rooms = rooms_with(|_| {});
    let router = bare(&rooms);
    let device = Device::new(4);
    let mut a = join_sync(&router, "", &device, &[]).await;
    let (mut waiting, _) = open(&router, &format!("/sync/{}", device.room), &[], &[])
        .await
        .expect("upgrade");
    let nonce = read_challenge(&mut waiting).await;
    send_text(&mut a, "secret").await;
    assert_eq!(
        text_within(&mut waiting, Duration::from_millis(200)).await,
        None
    );
    // and it cannot talk to the room before it has proven itself either: a non-proof is refused
    send_text(&mut waiting, "hello room").await;
    assert_eq!(close_code(&mut waiting).await, 1008);
    assert_eq!(text_within(&mut a, Duration::from_millis(200)).await, None);
    drop(nonce);
}

#[tokio::test]
async fn the_others_are_told_when_a_device_leaves() {
    let rooms = rooms_with(|_| {});
    let router = bare(&rooms);
    let device = Device::new(5);
    let mut a = join_sync(&router, "", &device, &[]).await;
    let mut b = join_sync(&router, "", &device, &[]).await;
    drop(b.close(None).await);
    drop(b);
    assert_eq!(next_text(&mut a).await.as_deref(), Some(r#"{"s":"left"}"#));
}

#[tokio::test]
async fn the_ninth_proven_device_is_closed_with_1013() {
    let rooms = rooms_with(|_| {});
    let router = bare(&rooms);
    let device = Device::new(6);
    let mut held = Vec::new();
    for _ in 0..8 {
        held.push(join_sync(&router, "", &device, &[]).await);
    }
    let (mut ninth, _) = open(&router, &format!("/sync/{}", device.room), &[], &[])
        .await
        .expect("upgrade");
    let nonce = read_challenge(&mut ninth).await;
    send_text(&mut ninth, &device.answer(&device.room, &nonce)).await;
    assert_eq!(close_code(&mut ninth).await, 1013);
    assert_eq!(rooms.sync.peer_count(&device.room), 8);
}

#[tokio::test]
async fn the_seventeenth_device_still_proving_gets_429() {
    let rooms = rooms_with(|l| l.max_sockets_per_account = 100);
    let router = bare(&rooms);
    let path = format!("/sync/{ROOM}");
    let mut held = Vec::new();
    for _ in 0..16 {
        held.push(open(&router, &path, &[], &[]).await.expect("upgrade").0);
    }
    assert_eq!(open(&router, &path, &[], &[]).await.err(), Some(429));
}

#[tokio::test]
async fn an_idle_proven_device_is_closed_and_the_others_are_told() {
    let rooms = rooms_with(|l| {
        l.sync_idle = Duration::from_millis(300);
        l.ping_every = Duration::from_millis(50);
    });
    let router = bare(&rooms);
    let device = Device::new(7);
    let mut quiet = join_sync(&router, "", &device, &[]).await;
    let mut lively = join_sync(&router, "", &device, &[]).await;
    // keeps sending (a ping resets the idle time) while the other says nothing at all
    let quiet_closed = tokio::spawn(async move { close_code(&mut quiet).await });
    let mut told = false;
    for _ in 0..100 {
        if rooms.sync.peer_count(&device.room) == 1 {
            break;
        }
        send_text(&mut lively, "ping").await;
        loop {
            match next_text(&mut lively).await.as_deref() {
                Some("pong") => break,
                Some(r#"{"s":"left"}"#) => told = true,
                other => panic!("unexpected {other:?}"),
            }
        }
        tokio::time::sleep(Duration::from_millis(60)).await;
    }
    assert_eq!(
        rooms.sync.peer_count(&device.room),
        1,
        "the quiet one was closed"
    );
    assert_eq!(quiet_closed.await.expect("task"), 1001);
    assert!(told || next_text(&mut lively).await.as_deref() == Some(r#"{"s":"left"}"#));
}

// ---- limits (both kinds of room) -----------------------------------------------------------

#[tokio::test]
async fn oversize_and_binary_frames_close_with_1008() {
    let rooms = rooms_with(|_| {});
    let router = bare(&rooms);
    let device = Device::new(8);

    let mut sender = join_sync(&router, "", &device, &[]).await;
    let _other = join_sync(&router, "", &device, &[]).await;
    send_text(&mut sender, &"a".repeat(65_536)).await; // exactly the limit: fine
    send_text(&mut sender, &"a".repeat(65_537)).await;
    assert_eq!(close_code(&mut sender).await, 1008);

    let mut sender = join_sync(&router, "", &device, &[]).await;
    sender
        .send(Message::Binary(vec![1, 2, 3].into()))
        .await
        .expect("send");
    assert_eq!(close_code(&mut sender).await, 1008);

    // the same in a live room
    let mut a = live(&router, ROOM).await;
    let mut b = live(&router, ROOM).await;
    send_text(&mut a, &"b".repeat(65_537)).await;
    assert_eq!(close_code(&mut a).await, 1008);
    b.send(Message::Binary(vec![0].into())).await.expect("send");
    assert_eq!(close_code(&mut b).await, 1008);
}

#[tokio::test]
async fn sixty_one_frames_in_a_second_close_with_1008() {
    let rooms = rooms_with(|_| {});
    let router = bare(&rooms);
    let device = Device::new(9);
    // (the proof frame counts as one)
    let mut a = join_sync(&router, "", &device, &[]).await;
    let mut b = join_sync(&router, "", &device, &[]).await;
    for i in 0..70 {
        send_text(&mut a, &format!("f{i}")).await;
    }
    assert_eq!(close_code(&mut a).await, 1008);
    // the others were not disturbed: they got the frames that were within the cap
    assert_eq!(next_text(&mut b).await.as_deref(), Some("f0"));

    let mut x = live(&router, ROOM).await;
    let mut y = live(&router, ROOM).await;
    for i in 0..60 {
        send_text(&mut x, &format!("g{i}")).await;
    }
    for i in 0..60 {
        assert_eq!(next_text(&mut y).await, Some(format!("g{i}")));
    }
    for _ in 0..61 {
        send_text(&mut x, "more").await;
    }
    assert_eq!(close_code(&mut x).await, 1008);
}

// ---- /live ---------------------------------------------------------------------------------

#[tokio::test]
async fn live_rooms_relay_and_answer_ping() {
    let rooms = rooms_with(|_| {});
    let router = bare(&rooms);
    let mut a = live(&router, ROOM).await;
    let mut b = live(&router, ROOM).await;
    let mut elsewhere = live(&router, "ffeeddccbbaa99887766554433221100").await;
    send_text(&mut a, r#"{"p":"x"}"#).await;
    assert_eq!(next_text(&mut b).await.as_deref(), Some(r#"{"p":"x"}"#));
    assert_eq!(text_within(&mut a, Duration::from_millis(200)).await, None);
    assert_eq!(
        text_within(&mut elsewhere, Duration::from_millis(100)).await,
        None
    );
    send_text(&mut b, "ping").await;
    assert_eq!(next_text(&mut b).await.as_deref(), Some("pong"));
    assert_eq!(text_within(&mut a, Duration::from_millis(200)).await, None);
}

#[tokio::test]
async fn a_revoked_account_or_device_is_closed_at_once_and_others_stay() {
    let rooms = rooms_with(|_| {});
    let router = bare(&rooms);
    let connect = |account: &'static str, device: &'static str| {
        let headers = [("x-account", account), ("x-device", device)];
        let router = router.clone();
        async move {
            open(&router, &format!("/live/{ROOM}"), &headers, &[])
                .await
                .expect("upgrade")
                .0
        }
    };
    // account 41 has devices 411 and 412; account 42 has device 421.
    let mut d1 = connect("41", "411").await;
    let mut d2 = connect("41", "412").await;
    let mut other = connect("42", "421").await;

    revocations().device(uuid::Uuid::from_u128(411));
    assert_eq!(close_code(&mut d1).await, 1008);
    send_text(&mut d2, "ping").await;
    assert_eq!(next_text(&mut d2).await.as_deref(), Some("pong"));
    send_text(&mut other, "ping").await;
    assert_eq!(next_text(&mut other).await.as_deref(), Some("pong"));

    revocations().account(uuid::Uuid::from_u128(41));
    assert_eq!(close_code(&mut d2).await, 1008);
    send_text(&mut other, "ping").await;
    assert_eq!(next_text(&mut other).await.as_deref(), Some("pong"));
    let account = AccountId::from_uuid(uuid::Uuid::from_u128(41));
    assert!(eventually(|| rooms.sockets.count(account) == 0).await);
}

#[tokio::test]
async fn the_ninth_live_device_gets_429_and_no_websocket() {
    let rooms = rooms_with(|l| l.max_sockets_per_account = 100);
    let router = bare(&rooms);
    let mut held = Vec::new();
    for _ in 0..8 {
        held.push(live(&router, ROOM).await);
    }
    assert_eq!(
        open(&router, &format!("/live/{ROOM}"), &[], &[])
            .await
            .err(),
        Some(429)
    );
    // a place frees up when a device leaves
    drop(held.pop());
    assert!(eventually(|| rooms.live.peer_count(ROOM) == 7).await);
    assert!(
        open(&router, &format!("/live/{ROOM}"), &[], &[])
            .await
            .is_ok()
    );
}

// ---- memory, slow consumers, per-account cap -----------------------------------------------

#[tokio::test]
async fn rooms_vanish_when_the_last_device_leaves() {
    let rooms = rooms_with(|_| {});
    let router = bare(&rooms);
    let device = Device::new(10);
    let a = join_sync(&router, "", &device, &[]).await;
    let b = join_sync(&router, "", &device, &[]).await;
    let x = live(&router, ROOM).await;
    let (waiting, _) = open(&router, &format!("/sync/{ROOM}"), &[], &[])
        .await
        .expect("upgrade");
    assert_eq!(rooms.sync.room_count(), 2);
    assert_eq!(rooms.live.room_count(), 1);
    drop((a, b, x, waiting));
    assert!(eventually(|| rooms.sync.room_count() == 0 && rooms.live.room_count() == 0).await);
    let account = AccountId::from_uuid(uuid::Uuid::from_u128(1));
    assert!(eventually(|| rooms.sockets.count(account) == 0).await);
}

#[tokio::test]
async fn a_slow_device_is_dropped_and_the_others_keep_going() {
    let rooms = rooms_with(|l| {
        l.queue = 4;
        l.send_timeout = Duration::from_millis(300);
    });
    let router = bare(&rooms);
    let device = Device::new(11);
    let mut talker = join_sync(&router, "", &device, &[]).await;
    let mut fast = join_sync(&router, "", &device, &[]).await;
    let _slow = join_sync(&router, "", &device, &[]).await; // never reads
    assert_eq!(rooms.sync.peer_count(&device.room), 3);
    // (the pipe holds a megabyte, so enough has to be sent to fill it and the queue behind it)
    let chunk = "x".repeat(60_000);
    for i in 0..40 {
        send_text(&mut talker, &chunk).await;
        assert_eq!(
            next_text(&mut fast).await.as_deref(),
            Some(chunk.as_str()),
            "{i}"
        );
        if i % 50 == 49 {
            tokio::time::sleep(Duration::from_millis(1100)).await;
        }
    }
    assert!(
        eventually(|| rooms.sync.peer_count(&device.room) == 2).await,
        "the slow one is gone"
    );
    send_text(&mut talker, "still fine").await;
    // (the others are told that the slow one left)
    let mut got = next_text(&mut fast).await;
    if got.as_deref() == Some(r#"{"s":"left"}"#) {
        got = next_text(&mut fast).await;
    }
    assert_eq!(got.as_deref(), Some("still fine"));
}

#[tokio::test]
async fn one_account_cannot_hold_more_sockets_than_the_cap() {
    let rooms = rooms_with(|l| l.max_sockets_per_account = 3);
    let router = bare(&rooms);
    let mine = [("x-account", "7")];
    let theirs = [("x-account", "8")];
    let mut held = Vec::new();
    for i in 0..3 {
        let room = format!("{i:032x}");
        held.push(
            open(&router, &format!("/live/{room}"), &mine, &[])
                .await
                .expect("upgrade")
                .0,
        );
    }
    let path = format!("/live/{ROOM}");
    assert_eq!(open(&router, &path, &mine, &[]).await.err(), Some(429));
    let sync_path = format!("/sync/{ROOM}");
    assert_eq!(open(&router, &sync_path, &mine, &[]).await.err(), Some(429));
    assert!(
        open(&router, &path, &theirs, &[]).await.is_ok(),
        "another account is fine"
    );
    drop(held.pop());
    let mut tries = 0;
    while open(&router, &path, &mine, &[]).await.is_err() && tries < 100 {
        tries += 1;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(tries < 100, "the place came back");
}

// ---- the real router, without a database: what is refused before the database is asked -----

fn lazy_state() -> AppState {
    use notation_server::config::Config;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgres://nobody@127.0.0.1:1/none")
        .expect("lazy pool");
    let cfg = Config {
        database_url: "postgres://nobody@127.0.0.1:1/none".into(),
        data_dir: std::env::temp_dir().join("notation-server-rooms-test"),
        bind: "127.0.0.1:0".into(),
        max_file_bytes: 1024,
        default_quota_bytes: 1024,
        trust_proxy: false,
        rate_ip_per_min: 10_000,
        rate_account_per_min: 10_000,
        max_sockets_per_account: 32,
        host_worker_bin: None,
        host_worker_eager: false,
        host_worker_max_rooms: 8,
        host_worker_require_sandbox: false,
        web_dir: None,
    };
    AppState::new(pool, cfg)
}

#[tokio::test]
async fn the_real_endpoints_refuse_without_a_valid_token() {
    let router = notation_server::app::router(lazy_state());
    for kind in ["sync", "live"] {
        let path = format!("/api/{kind}/{ROOM}");
        assert_eq!(
            open(&router, &path, &[], &[]).await.err(),
            Some(401),
            "no token"
        );
        let bad = [("authorization", "Bearer not-a-token")];
        assert_eq!(open(&router, &path, &bad, &[]).await.err(), Some(401));
        let wrong_scheme = [("authorization", "Basic abc")];
        assert_eq!(
            open(&router, &path, &wrong_scheme, &[]).await.err(),
            Some(401)
        );
        // a subprotocol that is not the token one is not a token
        let other = ["chat"];
        assert_eq!(open(&router, &path, &[], &other).await.err(), Some(401));
        let malformed = ["notation-token.nonsense"];
        assert_eq!(open(&router, &path, &[], &malformed).await.err(), Some(401));
        // a token in the query is not read
        let query = format!("{path}?token={}", "A".repeat(43));
        assert_eq!(open(&router, &query, &[], &[]).await.err(), Some(401));
        // not a room name: 404, whatever the token
        let bad_room = format!("/api/{kind}/nothex");
        assert_eq!(open(&router, &bad_room, &[], &[]).await.err(), Some(404));
        let upper = format!("/api/{kind}/{}", ROOM.to_uppercase());
        assert_eq!(open(&router, &upper, &[], &[]).await.err(), Some(404));
    }
}

#[tokio::test]
async fn a_plain_request_to_a_room_is_a_404() {
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;
    let router = notation_server::app::router(lazy_state());
    let req = Request::get(format!("/api/sync/{ROOM}"))
        .body(Body::empty())
        .expect("req");
    let resp = router.oneshot(req).await.expect("response");
    assert_eq!(resp.status(), 404);
}
