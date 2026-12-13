import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:notation_content/collab/transport.dart';
import 'package:notation_host_worker/src/protocol.dart';
import 'package:notation_host_worker/src/worker.dart';
import 'package:test/test.dart';

/// What the Rust server does, in the process of the test: it speaks the framed protocol to a [HostWorker] over two streams.
class Driver {
  final StreamController<List<int>> _toWorker = StreamController();
  final StreamController<List<int>> _fromWorker = StreamController();
  final List<WorkerMessage> received = [];
  final FrameDecoder _decoder = FrameDecoder();
  final Map<String, DriverChannel> _channels = {}; // "room/peer"
  late final HostWorker worker;
  late final Future<void> finished;
  int _scanned = 0;

  Driver(String root,
      {int maxFrameBytes = defaultMaxFrameBytes,
      Duration saveAfter = const Duration(milliseconds: 40),
      Duration saveWithin = const Duration(milliseconds: 400),
      int maxPeersPerRoom = 64}) {
    worker = HostWorker(
      input: _toWorker.stream,
      output: _fromWorker.sink,
      root: root,
      maxFrameBytes: maxFrameBytes,
      saveAfter: saveAfter,
      saveWithin: saveWithin,
      maxPeersPerRoom: maxPeersPerRoom,
    );
    _fromWorker.stream.listen((chunk) {
      for (final ev in _decoder.add(chunk)) {
        if (ev is! FramePayload) continue;
        final m = decodeMessage(ev.payload);
        received.add(m);
        if (m.type == 'frame') _channels['${m.str('room')}/${m.str('peer')}']?._fromHost(m.body);
        if (m.type == 'close_peer') _channels['${m.str('room')}/${m.str('peer')}']?._hostClosed();
      }
    });
    finished = worker.run();
  }

  /// Writes a message to the worker.
  void send(Map<String, Object?> header, [Uint8List? body]) => _toWorker.add(encodeFramedMessage(header, body));

  /// Writes bytes to the worker as they are (garbage, a frame in pieces).
  void sendRaw(List<int> bytes) => _toWorker.add(bytes);

  Future<void> closeInput() => _toWorker.close();

  /// The first message after the ones already looked at that [test]s true for.
  Future<WorkerMessage> next(bool Function(WorkerMessage m) test, {Duration timeout = const Duration(seconds: 20)}) async {
    final end = DateTime.now().add(timeout);
    while (true) {
      for (; _scanned < received.length; _scanned++) {
        if (test(received[_scanned])) return received[_scanned++];
      }
      if (DateTime.now().isAfter(end)) fail('no such message arrived; got: ${received.map((m) => m.header['t']).toList()}');
      await Future<void>.delayed(const Duration(milliseconds: 5));
    }
  }

  Future<WorkerMessage> nextOfType(String type) => next((m) => m.type == type);

  /// Skips what arrived so far.
  void forget() => _scanned = received.length;

  List<WorkerMessage> all(String type) => [for (final m in received) if (m.type == type) m];

  /// Opens [room] on the note at [path] (relative to the root) and waits for the answer: `room_opened`, or the `error`.
  Future<WorkerMessage> open(String room, String path, Uint8List secret, {bool create = false, Uint8List? bytes, Map<String, Object?> more = const {}}) async {
    send({'t': 'open_room', 'room': room, 'path': path, 'secret': base64Url.encode(secret).replaceAll('=', ''), 'create': create, ...more}, bytes);
    return next((m) => (m.type == 'room_opened' || m.type == 'error') && (m.str('room') == room || m.type == 'error'));
  }

  /// A guest's way to the host, over the worker: connecting tells the worker a peer joined.
  DriverJoin join(String room, String peer) => DriverJoin(this, room, peer);
}

class DriverJoin implements JoinTransport {
  final Driver driver;
  final String room, peer;
  bool down = false;
  final List<DriverChannel> _open = [];
  int _count = 0;
  DriverJoin(this.driver, this.room, this.peer);

  @override
  void Function(String stage)? onStage;

  @override
  Future<PeerChannel> connect() async {
    if (down) throw StateError('no network');
    final id = '$peer-${_count++}';
    final c = DriverChannel(driver, room, id);
    driver._channels['$room/$id'] = c;
    _open.add(c);
    unawaited(c.closed.then((_) => _open.remove(c)));
    driver.send({'t': 'peer_joined', 'room': room, 'peer': id});
    return c;
  }

  /// The guest's socket dies.
  Future<void> cut() async {
    for (final c in List.of(_open)) {
      await c.close();
    }
  }
}

/// The guest's end of a link that goes through the server: what it sends is a `frame` to the worker.
class DriverChannel implements PeerChannel {
  final Driver driver;
  final String room, peer;
  final _in = StreamController<Uint8List>();
  final _closed = Completer<void>();
  DriverChannel(this.driver, this.room, this.peer);

  void _fromHost(Uint8List m) {
    if (!_in.isClosed) _in.add(Uint8List.fromList(m));
  }

  void _hostClosed() {
    if (_closed.isCompleted) return;
    _closed.complete();
    _in.close();
  }

  @override
  Stream<Uint8List> get messages => _in.stream;

  @override
  Future<void> send(Uint8List message) async {
    if (_closed.isCompleted) throw StateError('the link is closed');
    driver.send({'t': 'frame', 'room': room, 'peer': peer}, message);
  }

  @override
  Future<String> binding() async => 'bridge';

  @override
  Future<void> get closed => _closed.future;

  @override
  Future<void> close() async {
    if (_closed.isCompleted) return;
    _closed.complete();
    await _in.close();
    driver.send({'t': 'peer_left', 'room': room, 'peer': peer});
  }
}

Directory tempRoot() => Directory.systemTemp.createTempSync('host_worker_test_');
