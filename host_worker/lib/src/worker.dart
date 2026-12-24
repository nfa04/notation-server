import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:notation_content/data/note_file.dart' show NoteFileException;

import 'paths.dart';
import 'protocol.dart';
import 'room.dart';

/// The host worker: reads framed messages from the server, runs one [HostRoom] for each open note, and writes framed messages back.
///
/// Everything from the server is treated as untrusted-after-auth: a frame that is not a message, a message that is not understood, a
/// room that is not open, a note that cannot be read, a room that crashes - each is told with an `error` message and nothing else
/// happens; the worker itself only ends on `shutdown` or when its input ends.
class HostWorker {
  final Stream<List<int>> _input;
  final StreamSink<List<int>> _output;
  final RootedPaths paths;
  final int maxFrameBytes;
  final int maxRooms;
  final int maxPeersPerRoom;
  final Duration saveAfter, saveWithin;

  final Map<String, HostRoom> _rooms = {};
  final Set<String> _opening = {};
  final Map<String, Set<String>> _peers = {};
  final Completer<void> _done = Completer<void>();
  bool _shuttingDown = false;
  int _pending = 0;
  Future<void> _queue = Future.value();

  HostWorker({
    required Stream<List<int>> input,
    required StreamSink<List<int>> output,
    required String root,
    this.maxFrameBytes = defaultMaxFrameBytes,
    this.maxRooms = 256,
    this.maxPeersPerRoom = 64,
    this.saveAfter = const Duration(seconds: 2),
    this.saveWithin = const Duration(seconds: 10),
  })  : _input = input,
        _output = output,
        paths = RootedPaths(root);

  /// The rooms that are open (for the tests).
  Iterable<String> get openRooms => _rooms.keys;

  HostRoom? room(String id) => _rooms[id];

  /// Runs until `shutdown` arrives or the input ends; every open room is written and closed before it returns.
  Future<void> run() async {
    _write({'t': 'hello', 'protocol': workerProtocolVersion, 'edit_format_version': editFormatVersion, 'worker_version': workerVersion});
    final decoder = FrameDecoder(maxBytes: maxFrameBytes);
    late final StreamSubscription<List<int>> sub;
    sub = _input.listen(
      (chunk) {
        for (final ev in decoder.add(chunk)) {
          switch (ev) {
            case FrameTooLarge(:final length):
              _error('frame_too_large', 'a frame of $length bytes is over the cap of $maxFrameBytes and was dropped');
            case FramePayload(:final payload):
              // messages are handled one after the other, in the order they came
              _pending++;
              if (_pending >= 64) {
                sub.pause();
              }
              _queue = _queue.then((_) => _handle(payload)).catchError((Object e) {
                _error('internal', 'a message could not be handled: $e');
              }).whenComplete(() {
                _pending--;
                if (_pending <= 32 && sub.isPaused) {
                  sub.resume();
                }
              });
          }
        }
      },
      onError: (Object e) => _error('input', '$e'),
      onDone: () {
        _queue = _queue.then((_) => _shutdown());
      },
      cancelOnError: false,
    );
    await _done.future;
    await sub.cancel();
    await _output.close().catchError((Object _) {});
  }

  void _write(Map<String, Object?> header, [Uint8List? body]) {
    try {
      _output.add(encodeFramedMessage(header, body));
    } catch (_) {
      // (the server is gone: the input ends next)
    }
  }

  void _error(String code, String message, {String? room, String? peer}) {
    _write({'t': 'error', 'code': code, 'message': message, 'room': ?room, 'peer': ?peer});
  }

  static final _idPattern = RegExp(r'^[A-Za-z0-9._:-]{1,128}$');

  Future<void> _handle(Uint8List payload) async {
    final WorkerMessage m;
    try {
      m = decodeMessage(payload);
    } on ProtocolException catch (e) {
      _error('bad_message', e.message);
      return;
    }
    if (_shuttingDown) return;
    switch (m.type) {
      case 'hello':
        return; // (the server's greeting: nothing to answer, the worker has said its own)
      case 'open_room':
        return _openRoom(m);
      case 'peer_joined':
        return _peerJoined(m);
      case 'frame':
        return _frame(m);
      case 'peer_left':
        return _peerLeft(m);
      case 'close_room':
        return _closeRoom(m);
      case 'save':
        final r = _roomOf(m);
        if (r != null) await r.flush();
      case 'shutdown':
        await _shutdown();
      default:
        _error('unknown_type', 'unknown message type "${m.type}"');
    }
  }

  /// The id of the room in [m], if it names one that is open (otherwise the error is told).
  HostRoom? _roomOf(WorkerMessage m) {
    final id = m.str('room');
    if (id == null) {
      _error('bad_message', '${m.type} has no room');
      return null;
    }
    final r = _rooms[id];
    if (r == null) _error('no_such_room', 'room "$id" is not open', room: id);
    return r;
  }

  Future<void> _openRoom(WorkerMessage m) async {
    final id = m.str('room');
    if (id == null || !_idPattern.hasMatch(id)) return _error('bad_message', 'open_room needs a room id of 1 to 128 characters of A-Z a-z 0-9 . _ : -');
    if (_rooms.containsKey(id) || _opening.contains(id)) return _error('room_exists', 'room "$id" is open already', room: id);
    if (_rooms.length + _opening.length >= maxRooms) return _error('too_many_rooms', 'the worker hosts at most $maxRooms rooms', room: id);
    final rel = m.str('path');
    final secretText = m.str('secret');
    if (rel == null || secretText == null) return _error('bad_message', 'open_room needs path and secret', room: id);
    final String full;
    try {
      full = paths.resolve(rel);
    } on PathRefused catch (e) {
      return _error('bad_path', e.message, room: id);
    }
    final Uint8List secret;
    try {
      secret = Uint8List.fromList(base64Url.decode(base64Url.normalize(secretText)));
    } on FormatException {
      return _error('bad_secret', 'the secret is not base64url', room: id);
    }
    if (secret.length != 32) return _error('bad_secret', 'the secret must be 32 bytes', room: id);
    final uid = m.str('host_uid');
    final hostName = (m.str('host_name') ?? '').trim();
    final config = RoomConfig(
      room: id,
      path: full,
      relativePath: rel,
      secret: secret,
      bytes: m.body.isEmpty ? null : m.body,
      create: m.flag('create') ?? false,
      noteId: m.str('note_id'),
      hostName: hostName.isEmpty ? 'Server' : hostName,
      hostUid: uid,
      saveAfter: saveAfter,
      saveWithin: saveWithin,
      maxBytes: m.integer('max_bytes'),
    );
    _opening.add(id);
    try {
      final events = RoomEvents(
        sendFrame: (peer, bytes) => _write({'t': 'frame', 'room': id, 'peer': peer}, bytes),
        closePeer: (peer, reason) {
          _peers[id]?.remove(peer);
          _write({'t': 'close_peer', 'room': id, 'peer': peer, 'reason': reason});
        },
        saved: (path, size) => _write({'t': 'saved', 'room': id, 'path': path, 'size': size}),
        error: (code, message, {String? peer}) => _error(code, message, room: id, peer: peer),
      );
      // the room lives in a zone of its own: an error that nobody catches inside it ends that room, not the worker
      final opened = Completer<HostRoom>();
      runZonedGuarded(() async {
        try {
          opened.complete(await HostRoom.open(config, events));
        } catch (e, s) {
          if (!opened.isCompleted) opened.completeError(e, s);
        }
      }, (error, stack) {
        if (!opened.isCompleted) {
          opened.completeError(error, stack);
        } else {
          unawaited(_crashed(id, error));
        }
      });
      final room = await opened.future;
      _rooms[id] = room;
      _peers[id] = {};
      _write({'t': 'room_opened', 'room': id});
    } on NoteFileException catch (e) {
      _error('bad_note', e.message, room: id);
    } on FileSystemException catch (e) {
      _error('note_unreadable', '${e.message} (${e.path ?? rel})', room: id);
    } catch (e) {
      _error('open_failed', '$e', room: id);
    } finally {
      _opening.remove(id);
    }
  }

  Future<void> _crashed(String id, Object error) async {
    final room = _rooms.remove(id);
    _peers.remove(id);
    _error('room_crashed', 'the room crashed: $error', room: id);
    if (room == null) return;
    try {
      await room.close();
    } catch (_) {
      // (it crashed: what it could not write is lost, the file on disk is the last good one)
    }
    _write({'t': 'room_closed', 'room': id, 'reason': 'crashed'});
  }

  void _peerJoined(WorkerMessage m) {
    final r = _roomOf(m);
    final peer = m.str('peer');
    if (r == null) return;
    if (peer == null || !_idPattern.hasMatch(peer)) return _error('bad_message', 'peer_joined needs a peer id', room: m.str('room'));
    final set = _peers[m.str('room')]!;
    if (!set.contains(peer) && set.length >= maxPeersPerRoom) {
      _write({'t': 'close_peer', 'room': m.str('room'), 'peer': peer, 'reason': 'the room is full'});
      return;
    }
    set.add(peer);
    _guard(m.str('room')!, () => r.peerJoined(peer));
  }

  void _frame(WorkerMessage m) {
    final r = _roomOf(m);
    final peer = m.str('peer');
    if (r == null) return;
    if (peer == null) return _error('bad_message', 'frame has no peer', room: m.str('room'));
    if (!_guard(m.str('room')!, () => r.frame(peer, m.body))) {
      _error('no_such_peer', 'peer "$peer" is not in room "${m.str('room')}"', room: m.str('room'), peer: peer);
    }
  }

  void _peerLeft(WorkerMessage m) {
    final r = _roomOf(m);
    final peer = m.str('peer');
    if (r == null || peer == null) return;
    _peers[m.str('room')]?.remove(peer);
    _guard(m.str('room')!, () => r.peerLeft(peer));
  }

  /// Runs [f] for a room; an exception ends that room (told), not the worker. Returns what [f] returned (false after a crash).
  bool _guard(String id, Object? Function() f) {
    try {
      final r = f();
      return r is bool ? r : true;
    } catch (e) {
      unawaited(_crashed(id, e));
      return false;
    }
  }

  Future<void> _closeRoom(WorkerMessage m) async {
    final id = m.str('room');
    final r = _roomOf(m);
    if (r == null || id == null) return;
    _rooms.remove(id);
    _peers.remove(id);
    final discard = m.flag('discard') ?? false;
    await r.close(discard: discard);
    _write({'t': 'room_closed', 'room': id, 'reason': 'closed'});
  }

  Future<void> _shutdown() async {
    if (_shuttingDown) return;
    _shuttingDown = true;
    for (final id in _rooms.keys.toList()) {
      final r = _rooms.remove(id)!;
      try {
        await r.close();
      } catch (e) {
        _error('close_failed', '$e', room: id);
      }
      _write({'t': 'room_closed', 'room': id, 'reason': 'shutdown'});
    }
    _write({'t': 'bye'});
    if (!_done.isCompleted) _done.complete();
  }
}
