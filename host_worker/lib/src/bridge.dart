import 'dart:async';
import 'dart:typed_data';

import 'package:notation_content/collab/transport.dart';

/// The link to one guest, as the server's socket for it: what the guest sent (sealed, and past the server's checks) is [deliver]ed in,
/// what the session sends goes out through [onSend]. It is only a pipe; the session seals everything itself.
class BridgeChannel implements PeerChannel {
  final String peer;

  /// Called with each message the session sends to the guest.
  final void Function(Uint8List message) onSend;

  /// Called once when the session (not the guest's side) closes the link.
  final void Function() onClosedHere;

  final _in = StreamController<Uint8List>();
  final _closed = Completer<void>();

  BridgeChannel(this.peer, {required this.onSend, required this.onClosedHere});

  bool get isClosed => _closed.isCompleted;

  /// A message from the guest.
  void deliver(Uint8List message) {
    if (isClosed || _in.isClosed) return;
    _in.add(message);
  }

  /// The guest's side is gone (its socket closed): the link ends, the server need not be told.
  void remoteGone() {
    if (isClosed) return;
    _closed.complete();
    unawaited(_in.close());
  }

  @override
  Stream<Uint8List> get messages => _in.stream;

  @override
  Future<void> send(Uint8List message) async {
    if (isClosed) throw StateError('the link is closed');
    onSend(message);
  }

  /// What ties the messages to a connection: the server terminates the guest's socket, and the session is sealed with its own key, so there
  /// is nothing to bind.
  @override
  Future<String> binding() async => 'bridge';

  @override
  Future<void> get closed => _closed.future;

  @override
  Future<void> close() async {
    if (isClosed) return;
    _closed.complete();
    await _in.close();
    onClosedHere();
  }
}

/// The host's door on the server: the worker makes a [BridgeChannel] when the server says a guest has connected.
class BridgeTransport extends HostTransport {
  final _incoming = StreamController<PeerChannel>();
  bool _closed = false;

  @override
  Stream<PeerChannel> get incoming => _incoming.stream;

  void connected(PeerChannel channel) {
    if (!_closed) _incoming.add(channel);
  }

  @override
  Future<void> close() async {
    if (_closed) return;
    _closed = true;
    await _incoming.close();
  }
}
