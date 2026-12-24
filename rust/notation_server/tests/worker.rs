//! Tests of the host-worker supervisor and the transparent-room sockets with a fake worker on
//! in-memory pipes. No database, no process, no network port.

mod common;

use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::extract::ws::WebSocketUpgrade;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use common::fake_worker::Fake;
use common::{WAIT, close_code, next_binary, open, send_binary, send_text};
use notation_server::ids::{AccountId, StorePath};
use notation_server::rooms::{Limits, Rooms};
use notation_server::worker::ws::run_peer;
use notation_server::worker::{
    JoinError, JoinRequest, SavedEvent, SavedFn, SavedOutcome, Unavailable, WorkerConfig, Workers,
};

struct Host {
    workers: Arc<Workers>,
    rooms: Arc<Rooms>,
    max_peers: usize,
}

fn account(n: u128) -> AccountId {
    AccountId::from_uuid(uuid::Uuid::from_u128(n))
}

fn fast() -> WorkerConfig {
    WorkerConfig {
        hello_timeout: Duration::from_millis(300),
        open_timeout: Duration::from_secs(3),
        backoff_base: Duration::from_millis(150),
        backoff_max: Duration::from_millis(400),
        cooldown: Duration::from_secs(30),
        stable_after: Duration::from_secs(30),
        ..WorkerConfig::default()
    }
}

type Saved = Arc<Mutex<Vec<SavedEvent>>>;

fn recording(outcome: SavedOutcome) -> (SavedFn, Saved) {
    let seen: Saved = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&seen);
    let f: SavedFn = Arc::new(move |ev| {
        sink.lock().unwrap().push(ev);
        Box::pin(async move { outcome })
    });
    (f, seen)
}

fn request(acct: AccountId, path: &str, max_peers: usize) -> JoinRequest {
    JoinRequest {
        account: acct,
        path: StorePath::parse(path).unwrap(),
        secret: [9; 32],
        create: false,
        note_id: None,
        host_name: "alice".into(),
        host_uid: "server:x".into(),
        max_peers,
        queue: 16,
        max_bytes: None,
        backup: None,
    }
}

async fn route(
    State(host): State<Arc<Host>>,
    Path(path): Path<String>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    let n = headers
        .get("x-account")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u128>().ok())
        .unwrap_or(1);
    let acct = account(n);
    let Ok(permit) = host.rooms.sockets.acquire(acct) else {
        return StatusCode::TOO_MANY_REQUESTS.into_response();
    };
    let session = match host
        .workers
        .join(request(acct, &path, host.max_peers))
        .await
    {
        Ok(s) => s,
        Err(JoinError::Unavailable(_)) => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
        Err(JoinError::RoomFull | JoinError::Busy) => {
            return StatusCode::TOO_MANY_REQUESTS.into_response();
        }
        Err(JoinError::Note(_)) => return StatusCode::UNPROCESSABLE_ENTITY.into_response(),
        Err(JoinError::BadPath) => return StatusCode::BAD_REQUEST.into_response(),
    };
    let limits = host.rooms.limits.clone();
    ws.on_upgrade(move |socket| run_peer(socket, session, permit, limits))
}

struct Setup {
    router: Router,
    fake: Arc<Fake>,
    workers: Arc<Workers>,
    saved: Saved,
}

fn setup_with(cfg: WorkerConfig, limits: Limits, outcome: SavedOutcome, max_peers: usize) -> Setup {
    let fake = Fake::new();
    let (saved_fn, saved) = recording(outcome);
    let workers = Workers::new(cfg, Some(fake.launcher()), saved_fn);
    let host = Arc::new(Host {
        workers: Arc::clone(&workers),
        rooms: Rooms::new(limits),
        max_peers,
    });
    let router = Router::new()
        .route("/room/{*path}", get(route))
        .with_state(host);
    Setup {
        router,
        fake,
        workers,
        saved,
    }
}

fn setup() -> Setup {
    setup_with(fast(), Limits::default(), SavedOutcome::Recorded, 8)
}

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

async fn join(s: &Setup, path: &str, account: u128) -> common::Client {
    let acct = account.to_string();
    let headers = [("x-account", acct.as_str())];
    open(&s.router, &format!("/room/{path}"), &headers, &[])
        .await
        .expect("upgrade")
        .0
}

#[tokio::test]
async fn a_peer_opens_the_room_and_frames_go_both_ways() {
    let s = setup();
    let mut c = join(&s, "notes/a.uninote", 1).await;
    // the worker's welcome frame reaches the peer as one binary frame
    assert_eq!(next_binary(&mut c).await.unwrap(), b"welcome");
    send_binary(&mut c, b"hello").await;
    assert_eq!(next_binary(&mut c).await.unwrap(), b"echo:hello");

    let open = s.fake.messages("open_room");
    assert_eq!(open.len(), 1);
    let h = &open[0].header;
    let acct = account(1).to_string();
    assert_eq!(h["path"], format!("{acct}/notes/a.uninote"));
    assert_eq!(h["create"], false);
    assert_eq!(h["host_name"], "alice");
    assert_eq!(h["secret"].as_str().unwrap().len(), 43);
    assert!(h["room"].as_str().unwrap().starts_with(&acct));
    assert_eq!(s.fake.count("peer_joined"), 1);
    assert!(
        s.workers
            .is_open(account(1), &StorePath::parse("notes/a.uninote").unwrap())
    );
}

#[tokio::test]
async fn frames_of_one_peer_are_not_given_to_another() {
    let s = setup();
    let mut a = join(&s, "n.uninote", 1).await;
    let mut b = join(&s, "n.uninote", 1).await;
    assert_eq!(next_binary(&mut a).await.unwrap(), b"welcome");
    assert_eq!(next_binary(&mut b).await.unwrap(), b"welcome");
    send_binary(&mut a, b"mine").await;
    assert_eq!(next_binary(&mut a).await.unwrap(), b"echo:mine");
    send_binary(&mut b, b"yours").await;
    assert_eq!(next_binary(&mut b).await.unwrap(), b"echo:yours");
    // one room on the worker for both peers
    assert_eq!(s.fake.count("open_room"), 1);
    assert_eq!(s.fake.count("peer_joined"), 2);
}

#[tokio::test]
async fn the_last_peer_leaving_closes_the_room_and_the_note_is_reported_saved() {
    let s = setup();
    let mut a = join(&s, "n.uninote", 1).await;
    let mut b = join(&s, "n.uninote", 1).await;
    let _ = next_binary(&mut a).await;
    let _ = next_binary(&mut b).await;
    drop(a);
    assert!(eventually(|| s.fake.count("peer_left") == 1).await);
    assert_eq!(s.fake.count("close_room"), 0, "one peer is still in");
    drop(b);
    assert!(eventually(|| s.fake.count("close_room") == 1).await);
    assert!(eventually(|| s.workers.room_count() == 0).await);
    let seen = s.saved.lock().unwrap().clone();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].account, account(1));
    assert_eq!(seen[0].path.as_str(), "n.uninote");
    assert!(eventually(|| !s.workers.is_open(account(1), &seen[0].path)).await);
}

#[tokio::test]
async fn a_room_can_be_opened_again_after_it_closed() {
    let s = setup();
    for _ in 0..3 {
        let mut c = join(&s, "n.uninote", 1).await;
        assert_eq!(next_binary(&mut c).await.unwrap(), b"welcome");
        drop(c);
    }
    assert!(eventually(|| s.fake.count("close_room") >= 2).await);
    assert_eq!(s.fake.launched(), 1, "the worker is started once");
}

#[tokio::test]
async fn rooms_of_two_accounts_are_separate_even_for_the_same_path() {
    let s = setup();
    let _a = join(&s, "n.uninote", 1).await;
    let _b = join(&s, "n.uninote", 2).await;
    let opens = s.fake.messages("open_room");
    assert_eq!(opens.len(), 2);
    let paths: Vec<_> = opens
        .iter()
        .map(|m| m.str("path").unwrap().to_owned())
        .collect();
    assert_ne!(paths[0], paths[1]);
    assert!(paths[0].ends_with("/n.uninote") && paths[1].ends_with("/n.uninote"));
    let rooms: Vec<_> = opens
        .iter()
        .map(|m| m.str("room").unwrap().to_owned())
        .collect();
    assert_ne!(rooms[0], rooms[1]);
}

#[tokio::test]
async fn a_text_frame_or_an_oversize_frame_closes_the_peer_with_1008() {
    let limits = Limits {
        room_frame_bytes: 100,
        ..Limits::default()
    };
    let s = setup_with(fast(), limits, SavedOutcome::Recorded, 8);
    let mut c = join(&s, "n.uninote", 1).await;
    let _ = next_binary(&mut c).await;
    send_text(&mut c, "ping").await;
    assert_eq!(close_code(&mut c).await, 1008);

    let mut c = join(&s, "n.uninote", 1).await;
    let _ = next_binary(&mut c).await;
    send_binary(&mut c, &[0u8; 101]).await;
    assert_eq!(close_code(&mut c).await, 1008);
    // the room lives on for the others
    let mut d = join(&s, "n.uninote", 1).await;
    send_binary(&mut d, b"ok").await;
    let mut got = Vec::new();
    while let Some(b) = next_binary(&mut d).await {
        got.push(b);
        if got.len() == 2 {
            break;
        }
    }
    assert_eq!(got, vec![b"welcome".to_vec(), b"echo:ok".to_vec()]);
}

#[tokio::test]
async fn too_many_frames_in_a_second_close_the_peer() {
    let limits = Limits {
        room_frames_per_second: 5,
        ..Limits::default()
    };
    let s = setup_with(fast(), limits, SavedOutcome::Recorded, 8);
    let mut c = join(&s, "n.uninote", 1).await;
    for _ in 0..8 {
        send_binary(&mut c, b"x").await;
    }
    assert_eq!(close_code(&mut c).await, 1008);
}

#[tokio::test]
async fn exceeding_room_byte_rate_closes_abusive_peer_without_affecting_others() {
    let limits = Limits {
        room_bytes_per_second: 100,
        ..Limits::default()
    };
    let s = setup_with(fast(), limits, SavedOutcome::Recorded, 8);
    let mut a = join(&s, "n.uninote", 1).await;
    let mut b = join(&s, "n.uninote", 1).await;
    assert_eq!(next_binary(&mut a).await.unwrap(), b"welcome");
    assert_eq!(next_binary(&mut b).await.unwrap(), b"welcome");
    for _ in 0..3 {
        send_binary(&mut a, &[0u8; 40]).await;
    }
    assert_eq!(close_code(&mut a).await, 1008);
    send_binary(&mut b, b"ok").await;
    assert_eq!(next_binary(&mut b).await.unwrap(), b"echo:ok");
}

#[tokio::test]
async fn the_worker_can_close_a_peer() {
    let s = setup();
    let mut a = join(&s, "n.uninote", 1).await;
    let mut b = join(&s, "n.uninote", 1).await;
    let _ = next_binary(&mut a).await;
    let _ = next_binary(&mut b).await;
    send_binary(&mut a, b"kick").await;
    assert_eq!(close_code(&mut a).await, 1001);
    // the other peer is still served
    send_binary(&mut b, b"x").await;
    assert_eq!(next_binary(&mut b).await.unwrap(), b"echo:x");
}

#[tokio::test]
async fn a_room_has_a_peer_limit() {
    let s = setup_with(fast(), Limits::default(), SavedOutcome::Recorded, 2);
    let _a = join(&s, "n.uninote", 1).await;
    let _b = join(&s, "n.uninote", 1).await;
    let acct = "1";
    let headers = [("x-account", acct)];
    let third = open(&s.router, "/room/n.uninote", &headers, &[]).await;
    assert_eq!(third.err(), Some(429));
    assert_eq!(
        s.workers
            .peer_count(account(1), &StorePath::parse("n.uninote").unwrap()),
        2
    );
}

#[tokio::test]
async fn a_note_the_worker_cannot_open_is_refused_and_leaves_no_room() {
    let s = setup();
    let headers = [("x-account", "1")];
    let r = open(&s.router, "/room/bad.uninote", &headers, &[]).await;
    assert_eq!(r.err(), Some(422));
    assert_eq!(s.workers.room_count(), 0);
    assert!(s.workers.usable());
}

#[tokio::test]
async fn a_worker_with_another_edit_format_is_refused() {
    let s = setup();
    s.fake.version.store(2, Ordering::SeqCst);
    let headers = [("x-account", "1")];
    for _ in 0..2 {
        let r = open(&s.router, "/room/n.uninote", &headers, &[]).await;
        assert_eq!(r.err(), Some(503));
    }
    assert!(!s.workers.usable());
    assert_eq!(s.workers.availability(), Err(Unavailable::VersionMismatch));
    assert_eq!(
        s.fake.launched(),
        1,
        "a refused worker is not started again"
    );
    assert_eq!(s.fake.count("open_room"), 0);
}

#[tokio::test]
async fn without_a_worker_nothing_is_usable() {
    let (saved, _) = recording(SavedOutcome::Recorded);
    let workers = Workers::new(fast(), None, saved);
    assert!(!workers.usable());
    assert_eq!(workers.availability(), Err(Unavailable::NotConfigured));
    let r = workers.join(request(account(1), "n.uninote", 8)).await;
    assert_eq!(
        r.err(),
        Some(JoinError::Unavailable(Unavailable::NotConfigured))
    );
}

#[tokio::test]
async fn a_worker_that_does_not_say_hello_is_given_up_on() {
    let s = setup();
    s.fake.silent.store(true, Ordering::SeqCst);
    let headers = [("x-account", "1")];
    let r = open(&s.router, "/room/n.uninote", &headers, &[]).await;
    assert_eq!(r.err(), Some(503));
    assert_eq!(s.fake.launched(), 1);
}

#[tokio::test]
async fn a_crash_closes_the_peers_with_1013_and_the_worker_comes_back() {
    let s = setup();
    let mut c = join(&s, "n.uninote", 1).await;
    let _ = next_binary(&mut c).await;
    s.fake.crash();
    assert_eq!(close_code(&mut c).await, 1013);
    assert!(eventually(|| s.workers.room_count() == 0).await);

    // inside the back-off the server says so (503), afterwards the room opens on a new worker
    let headers = [("x-account", "1")];
    let early = open(&s.router, "/room/n.uninote", &headers, &[]).await;
    assert_eq!(early.err(), Some(503));
    tokio::time::sleep(Duration::from_millis(200)).await;
    let mut again = join(&s, "n.uninote", 1).await;
    assert_eq!(next_binary(&mut again).await.unwrap(), b"welcome");
    assert_eq!(s.fake.launched(), 2);
    assert_eq!(s.fake.count("open_room"), 2);
    // and it serves frames
    send_binary(&mut again, b"back").await;
    assert_eq!(next_binary(&mut again).await.unwrap(), b"echo:back");
}

#[tokio::test]
async fn a_worker_that_keeps_failing_is_benched() {
    let mut cfg = fast();
    cfg.max_crashes = 2;
    cfg.backoff_base = Duration::from_millis(10);
    let s = setup_with(cfg, Limits::default(), SavedOutcome::Recorded, 8);
    s.fake.fail_launch.store(true, Ordering::SeqCst);
    let headers = [("x-account", "1")];
    let first = open(&s.router, "/room/n.uninote", &headers, &[]).await;
    assert_eq!(first.err(), Some(503));
    assert!(s.workers.usable(), "one failure is not enough");
    tokio::time::sleep(Duration::from_millis(30)).await;
    let second = open(&s.router, "/room/n.uninote", &headers, &[]).await;
    assert_eq!(second.err(), Some(503));
    assert!(!s.workers.usable());
    assert_eq!(s.workers.availability(), Err(Unavailable::CrashedTooOften));
    // while benched it is not even tried
    let tried = s.fake.launched();
    let third = open(&s.router, "/room/n.uninote", &headers, &[]).await;
    assert_eq!(third.err(), Some(503));
    assert_eq!(s.fake.launched(), tried);
}

#[tokio::test]
async fn a_write_that_cannot_be_accounted_ends_the_room() {
    let s = setup_with(fast(), Limits::default(), SavedOutcome::Refused, 8);
    let mut a = join(&s, "n.uninote", 1).await;
    let mut b = join(&s, "n.uninote", 1).await;
    let _ = next_binary(&mut a).await;
    let _ = next_binary(&mut b).await;
    send_binary(&mut a, b"save").await;
    // both peers are closed (policy) and the worker is told to close the room
    assert_eq!(close_code(&mut a).await, 1008);
    assert_eq!(close_code(&mut b).await, 1008);
    assert!(eventually(|| s.fake.count("close_room") == 1).await);
    assert!(eventually(|| s.workers.room_count() == 0).await);
}

#[tokio::test]
async fn shutdown_asks_the_worker_to_exit() {
    let s = setup();
    let mut c = join(&s, "n.uninote", 1).await;
    let _ = next_binary(&mut c).await;
    s.workers.shutdown().await;
    assert_eq!(s.fake.count("shutdown"), 1);
}

#[tokio::test]
async fn every_account_has_a_worker_of_its_own() {
    let s = setup();
    let _a = join(&s, "n.uninote", 1).await;
    let _b = join(&s, "n.uninote", 2).await;
    let _again = join(&s, "m.uninote", 1).await;
    let started = s.fake.accounts.lock().unwrap().clone();
    assert_eq!(started, vec![Some(account(1)), Some(account(2))]);
    assert_eq!(s.workers.status().processes, 2);
    assert_eq!(s.workers.room_count(), 3);
}

#[tokio::test]
async fn a_worker_is_not_believed_about_the_notes_of_another_account() {
    let s = setup();
    let mut a = join(&s, "n.uninote", 1).await;
    let _ = next_binary(&mut a).await;
    let theirs = format!("claim {}/n.uninote", account(2));
    send_binary(&mut a, theirs.as_bytes()).await;
    // (its own account's note is recorded: a room can be let go of before the worker wrote it)
    let own = format!("claim {}/late.uninote", account(1));
    send_binary(&mut a, own.as_bytes()).await;
    assert!(eventually(|| !s.saved.lock().unwrap().is_empty()).await);
    let seen = s.saved.lock().unwrap().clone();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].account, account(1));
    assert_eq!(seen[0].path.as_str(), "late.uninote");
}

#[tokio::test]
async fn a_crash_takes_only_the_rooms_of_its_own_account() {
    let mut cfg = fast();
    cfg.max_crashes = 1;
    let s = setup_with(cfg, Limits::default(), SavedOutcome::Recorded, 8);
    let mut a = join(&s, "n.uninote", 1).await;
    let mut b = join(&s, "n.uninote", 2).await;
    let _ = next_binary(&mut a).await;
    let _ = next_binary(&mut b).await;
    s.fake.crash_of(account(1));
    assert_eq!(close_code(&mut a).await, 1013);
    send_binary(&mut b, b"still here").await;
    assert_eq!(next_binary(&mut b).await.unwrap(), b"echo:still here");
    // the first account is benched now, and nobody else is
    assert_eq!(
        s.workers.availability_for(account(1)),
        Err(Unavailable::CrashedTooOften)
    );
    assert_eq!(s.workers.availability_for(account(2)), Ok(()));
    assert!(s.workers.usable());
    let _c = join(&s, "n.uninote", 3).await;
}

#[tokio::test]
async fn the_room_limit_counts_the_rooms_of_all_accounts() {
    let mut cfg = fast();
    cfg.max_rooms = 2;
    let s = setup_with(cfg, Limits::default(), SavedOutcome::Recorded, 8);
    let a = join(&s, "n.uninote", 1).await;
    let _b = join(&s, "n.uninote", 2).await;
    let headers = [("x-account", "3")];
    let third = open(&s.router, "/room/n.uninote", &headers, &[]).await;
    assert_eq!(third.err(), Some(429));
    assert_eq!(s.fake.launched(), 2, "no worker for a room without a place");
    // a second peer of an open room needs no place
    let b2 = join(&s, "n.uninote", 2).await;
    drop(b2);
    drop(a);
    assert!(eventually(|| s.workers.room_count() == 1).await);
    let _c = join(&s, "n.uninote", 3).await;
}

#[tokio::test]
async fn a_worker_without_rooms_exits_and_a_new_room_starts_one_again() {
    let mut cfg = fast();
    cfg.idle_after = Duration::from_millis(100);
    let s = setup_with(cfg, Limits::default(), SavedOutcome::Recorded, 8);
    let mut c = join(&s, "n.uninote", 1).await;
    let _ = next_binary(&mut c).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(s.fake.count("shutdown"), 0, "a room is open");
    drop(c);
    assert!(eventually(|| s.fake.count("shutdown") == 1).await);
    assert!(eventually(|| !s.fake.runs(account(1))).await);
    assert_eq!(s.workers.availability_for(account(1)), Ok(()));
    // at once: exiting for want of rooms is no crash and has no delay
    let mut again = join(&s, "n.uninote", 1).await;
    assert_eq!(next_binary(&mut again).await.unwrap(), b"welcome");
    assert_eq!(s.fake.launched(), 2);
}

#[tokio::test]
async fn deleting_an_account_ends_its_worker() {
    let s = setup();
    let mut a = join(&s, "n.uninote", 1).await;
    let _b = join(&s, "n.uninote", 2).await;
    let _ = next_binary(&mut a).await;
    s.workers.drop_account_rooms(account(1)).await;
    assert_eq!(close_code(&mut a).await, 1008);
    assert!(eventually(|| !s.fake.runs(account(1))).await);
    assert!(s.fake.runs(account(2)));
    assert!(s.saved.lock().unwrap().is_empty(), "nothing was written");
}

#[tokio::test]
async fn warming_up_starts_a_worker_of_no_account_and_lets_it_go() {
    let s = setup();
    s.workers.warm_up().await;
    assert_eq!(*s.fake.accounts.lock().unwrap(), vec![None]);
    assert_eq!(s.fake.count("shutdown"), 1);
    let status = s.workers.status();
    assert_eq!(status.state, "idle");
    assert_eq!(status.worker_version.as_deref(), Some("fake"));
    assert_eq!(status.confined, Some(true));
    let _a = join(&s, "n.uninote", 1).await;
}
