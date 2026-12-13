import 'dart:convert';
import 'dart:typed_data';

/// The version of the framing and of the message envelope (see docs/server/worker-protocol.md). A change that old readers cannot
/// ignore raises it.
const workerProtocolVersion = 1;

/// The version of the edit format the worker hosts (`edit_format_version` of `GET /api/info`): a client's note model must not be newer.
const editFormatVersion = 1;

/// The worker's own version.
const workerVersion = '0.1.0';

/// The largest payload a frame may carry (the server's `MAX_FILE_BYTES` is 64 MiB, and a PDF travels in one session frame).
const defaultMaxFrameBytes = 64 * 1024 * 1024;

/// The largest JSON header of a message.
const maxHeaderBytes = 16 * 1024;

/// A frame that cannot be read as a message.
class ProtocolException implements Exception {
  final String message;
  const ProtocolException(this.message);
  @override
  String toString() => 'ProtocolException: $message';
}

/// One message: a JSON header (always with `t`, the type) and a binary body (empty when the message has none).
class WorkerMessage {
  final Map<String, Object?> header;
  final Uint8List body;
  WorkerMessage(this.header, [Uint8List? body]) : body = body ?? Uint8List(0);

  String get type => header['t'] as String;

  /// A string field of the header, or null when it is missing or of another type.
  String? str(String key) {
    final v = header[key];
    return v is String ? v : null;
  }

  int? integer(String key) {
    final v = header[key];
    return v is int ? v : null;
  }

  bool? flag(String key) {
    final v = header[key];
    return v is bool ? v : null;
  }
}

/// Puts [payload] behind its 4-byte big-endian length.
Uint8List frame(Uint8List payload) {
  final out = Uint8List(4 + payload.length);
  ByteData.sublistView(out).setUint32(0, payload.length);
  out.setRange(4, out.length, payload);
  return out;
}

/// The payload of a message: `u32 header length (big endian)`, the header as UTF-8 JSON, the body.
Uint8List encodeMessage(Map<String, Object?> header, [Uint8List? body]) {
  final head = utf8.encode(jsonEncode({'v': workerProtocolVersion, ...header}));
  if (head.length > maxHeaderBytes) throw ArgumentError('the header is too long');
  final b = body ?? Uint8List(0);
  final out = Uint8List(4 + head.length + b.length);
  ByteData.sublistView(out).setUint32(0, head.length);
  out.setRange(4, 4 + head.length, head);
  out.setRange(4 + head.length, out.length, b);
  return out;
}

/// A message as one frame, ready to be written.
Uint8List encodeFramedMessage(Map<String, Object?> header, [Uint8List? body]) => frame(encodeMessage(header, body));

/// Reads the payload of a frame as a message; throws [ProtocolException] for anything that is not one.
WorkerMessage decodeMessage(Uint8List payload) {
  if (payload.length < 4) throw const ProtocolException('payload shorter than its header length');
  final headLength = ByteData.sublistView(payload).getUint32(0);
  if (headLength > maxHeaderBytes || 4 + headLength > payload.length) throw const ProtocolException('bad header length');
  final Object? json;
  try {
    json = jsonDecode(utf8.decode(Uint8List.sublistView(payload, 4, 4 + headLength)));
  } on FormatException {
    throw const ProtocolException('the header is not JSON');
  }
  if (json is! Map) throw const ProtocolException('the header is not an object');
  final header = json.cast<String, Object?>();
  if (header['t'] is! String) throw const ProtocolException('the header has no type');
  final v = header['v'];
  if (v is! int || v < 1 || v > workerProtocolVersion) throw ProtocolException('unsupported protocol version: $v');
  return WorkerMessage(header, Uint8List.sublistView(payload, 4 + headLength));
}

/// What [FrameDecoder] found.
sealed class FrameEvent {}

/// A whole frame's payload.
class FramePayload extends FrameEvent {
  final Uint8List payload;
  FramePayload(this.payload);
}

/// A frame over the cap: its bytes were thrown away as they came (without being kept), and the stream goes on after it.
class FrameTooLarge extends FrameEvent {
  final int length;
  FrameTooLarge(this.length);
}

/// Cuts a byte stream into frames. Chunks may be any size; a frame over [maxBytes] is skipped without keeping it.
class FrameDecoder {
  final int maxBytes;
  FrameDecoder({this.maxBytes = defaultMaxFrameBytes});

  final _head = Uint8List(4);
  int _headHave = 0;
  int _want = -1; // the length of the frame being read (-1: reading the length)
  bool _skipping = false;
  BytesBuilder _body = BytesBuilder(copy: false);
  int _have = 0;

  /// Whether a frame is half read.
  bool get inFrame => _headHave > 0 || _want >= 0;

  /// Gives [chunk]; returns what it completed.
  List<FrameEvent> add(List<int> chunk) {
    final events = <FrameEvent>[];
    var i = 0;
    final data = chunk is Uint8List ? chunk : Uint8List.fromList(chunk);
    while (i < data.length) {
      if (_want < 0) {
        while (_headHave < 4 && i < data.length) {
          _head[_headHave++] = data[i++];
        }
        if (_headHave < 4) break;
        _want = ByteData.sublistView(_head).getUint32(0);
        _headHave = 0;
        _have = 0;
        _skipping = _want > maxBytes;
        _body = BytesBuilder(copy: false);
        if (_want == 0) {
          events.add(FramePayload(Uint8List(0)));
          _want = -1;
        }
        continue;
      }
      final n = (_want - _have) < (data.length - i) ? _want - _have : data.length - i;
      if (!_skipping) _body.add(Uint8List.sublistView(data, i, i + n));
      _have += n;
      i += n;
      if (_have == _want) {
        events.add(_skipping ? FrameTooLarge(_want) : FramePayload(_body.takeBytes()));
        _want = -1;
        _skipping = false;
        _body = BytesBuilder(copy: false);
      }
    }
    return events;
  }
}
