import 'dart:async';
import 'dart:io';
import 'dart:typed_data';

import 'package:notation_content/collab/invite.dart';
import 'package:notation_content/collab/replica.dart';
import 'package:notation_content/collab/session.dart';
import 'package:notation_content/data/note_data.dart';
import 'package:notation_content/data/note_file.dart';
import 'package:notation_content/data/note_pdfs.dart';
import 'package:notation_content/pdf/page_arrangement.dart';
import 'package:notation_content/models/canvas_models.dart';
import 'package:notation_content/models/image_item.dart';
// (the plain-VM copy of dart:ui's Offset: the analyzer of a program without Flutter cannot resolve the shim that picks it, see ui_types.dart)
// ignore: implementation_imports
import 'package:notation_content/src/ui_types_pure.dart' show Offset;

import 'bridge.dart';

/// How a room is made.
class RoomConfig {
  final String room;

  /// The file of the note (absolute, already checked by [RootedPaths]), and the name the server knows it by.
  final String path;
  final String relativePath;

  /// The secret of the session's invite (32 bytes): the guests seal everything with keys made from it.
  final Uint8List secret;

  /// The note as bytes, when the server gives it instead of the worker reading [path].
  final Uint8List? bytes;

  /// A note that does not exist yet is made (an empty one) instead of refused.
  final bool create;
  final String? noteId;
  final String hostName;
  final String? hostUid;

  /// A change is written this long after it, or at the latest [saveWithin] after the first one not yet written.
  final Duration saveAfter;
  final Duration saveWithin;
  final int? maxBytes;

  const RoomConfig({
    required this.room,
    required this.path,
    required this.relativePath,
    required this.secret,
    this.bytes,
    this.create = false,
    this.noteId,
    this.hostName = 'Server',
    this.hostUid,
    this.saveAfter = const Duration(seconds: 2),
    this.saveWithin = const Duration(seconds: 10),
    this.maxBytes,
  });
}

/// What a room tells the worker (which tells the server).
class RoomEvents {
  final void Function(String peer, Uint8List frame) sendFrame;
  final void Function(String peer, String reason) closePeer;
  final void Function(String path, int size) saved;
  final void Function(String code, String message, {String? peer}) error;
  const RoomEvents({required this.sendFrame, required this.closePeer, required this.saved, required this.error});
}

/// One open note: a headless host (the session engine of the app, with the guests' links on the server's sockets) and the note file kept
/// up to date.
class HostRoom {
  final RoomConfig config;
  final RoomEvents _events;
  final BridgeTransport _transport = BridgeTransport();
  final Map<String, BridgeChannel> _channels = {};
  late final CollabSession _session;
  late NoteData _note;
  ParsedNoteFile? _parsed;
  final Map<String, ({Uint8List bytes, String extension})> _images = {};
  final Map<String, String> _imagePathToId = {};

  /// The PDF of the note (the first file of a note with several) and the other files, as the note's store blobs (the note file's `source.pdf`
  /// and `pdfs/<n>.pdf`) have them. They change when a guest replaces the PDF.
  Uint8List? _pdf;
  List<Uint8List> _morePdfs = [];
  DateTime Function() clock;

  /// The zone the room runs in (see `HostWorker`): an error nobody catches in it ends this room.
  final Zone zone = Zone.current;

  Timer? _saveTimer, _lastGuestTimer;
  DateTime? _dirtySince;
  Future<void> _writing = Future.value();
  int _tmpCounter = 0;
  bool _closed = false;

  HostRoom._(this.config, this._events, this.clock);

  /// Opens the room: reads the note, makes the host session. Throws [NoteFileException] or [FileSystemException] when the note cannot be had.
  static Future<HostRoom> open(RoomConfig config, RoomEvents events, {DateTime Function()? clock}) async {
    final r = HostRoom._(config, events, clock ?? DateTime.now);
    await r._load();
    r._start();
    return r;
  }

  NoteData get note => _note;
  CollabSession get session => _session;
  bool get isClosed => _closed;
  int get peerCount => _channels.length;

  Future<void> _load() async {
    Uint8List? bytes = config.bytes;
    if (bytes == null) {
      final file = File(config.path);
      if (file.existsSync()) {
        bytes = await file.readAsBytes();
      } else if (!config.create) {
        throw FileSystemException('the note does not exist', config.relativePath);
      }
    }
    if (bytes == null) {
      _note = NoteData(id: config.noteId ?? config.room);
      return;
    }
    final parsed = decodeNoteFile(bytes);
    _parsed = parsed;
    _note = parsed.note;
    _images.addAll(parsed.images);
    // Replace archive-supplied paths with synthetic in-memory keys so Replica._readFile
    // can never read arbitrary local files from the host worker's filesystem.
    for (final list in _note.images.values) {
      for (var i = 0; i < list.length; i++) {
        final m = list[i];
        final ext = _images[m.id]?.extension ?? 'png';
        final memPath = 'mem:${m.id}.$ext';
        _imagePathToId[memPath] = m.id;
        list[i] = ImageItem(
          id: m.id,
          path: memPath,
          position: m.position,
          size: m.size,
          author: m.author,
          layer: m.layer,
          group: m.group,
        );
      }
    }
    _pdf = parsed.pdf;
    _morePdfs = [...parsed.morePdfs];
  }

  static const int _defaultMediaCapBytes = 64 * 1024 * 1024;

  int get _mediaLimit => config.maxBytes ?? _defaultMediaCapBytes;

  int _imagesBytes() {
    var total = 0;
    for (final entry in _images.values) {
      total += entry.bytes.length;
    }
    return total;
  }

  int _pdfsBytes() {
    var total = _pdf?.length ?? 0;
    for (final m in _morePdfs) {
      total += m.length;
    }
    return total;
  }

  Uint8List? _readImage(String path) {
    final id = _imagePathToId[path];
    return id == null ? null : _images[id]?.bytes;
  }

  void _start() {
    final invite = SessionInvite('ws://notation-server', config.secret);
    final binding = CollabBinding(
      note: () => _note,
      change: (f) {
        f();
        _dirty();
      },
      makeBox: (id) => TextBoxWidgetModel(id: id, position: Offset.zero),
      saveImage: (id, bytes, ext) {
        final prevBytes = _images[id]?.bytes.length ?? 0;
        if (_imagesBytes() - prevBytes + _pdfsBytes() + bytes.length > _mediaLimit) {
          _events.error('file_too_large', 'media exceeds room max_bytes');
          return '';
        }
        _images[id] = (bytes: bytes, extension: ext);
        final memPath = 'mem:$id.$ext';
        _imagePathToId[memPath] = id;
        return memPath;
      },
      readImage: _readImage,
      onNoteField: (f, d) => Replica.applyNoteField(_note, f, d),
      pdf: _providePdf,
      onPages: _arrangePdf,
      onPdf: _replacePdf,
      onLayout: _relayoutPdf,
    );
    _session = CollabSession.host(invite, _transport, binding, name: config.hostName, userId: config.hostUid);
    // the server has let the guest in already (it is signed in, and holds the secret): nobody here is asked
    _session.trust = (_) => true;
  }

  /// The PDF (or PDFs, with the table of their pages) of the note, for a guest who joins; null for a note without one.
  Future<SharedPdf?> _providePdf() async {
    final bytes = _pdf;
    final n = _note;
    if (bytes == null || n.pdfName == null) return null;
    final table = n.pdfs;
    if (table != null) {
      if (table.files.length != 1 + _morePdfs.length) return null;
      final files = [
        for (var i = 0; i < table.files.length; i++)
          SharedPdf(table.files[i].name, table.files[i].sha256, table.files[i].pages, i == 0 ? bytes : _morePdfs[i - 1]),
      ];
      return SharedPdf(files.first.name, files.first.sha256, files.first.pages, files.first.bytes, more: files.skip(1).toList(), layout: table.layout);
    }
    return SharedPdf(n.pdfName!, n.pdfSha256 ?? '', n.pdfPageCount ?? 0, bytes);
  }

  /// A guest put another PDF (or several, with their table) in place of the note's: the files are kept in the note file.
  Future<void> _replacePdf(SharedPdf pdf) async {
    if (_closed) return;
    final all = [pdf, ...pdf.more];
    var incomingBytes = 0;
    for (final p in all) {
      incomingBytes += p.bytes.length;
    }
    if (_imagesBytes() + incomingBytes > _mediaLimit) {
      _events.error('file_too_large', 'pdf exceeds room max_bytes');
      return;
    }
    final table = pdf.isTable ? pdf.table([for (var i = 0; i < all.length; i++) '']) : null;
    if (pdf.isTable && table == null) return;
    _note
      ..pdfs = table
      ..pdfName = pdf.name
      ..pdfSha256 = pdf.sha256
      ..pdfPageCount = table?.pageCount ?? pdf.pages;
    _pdf = pdf.bytes;
    _morePdfs = [for (final m in pdf.more) m.bytes];
    _dirty();
  }

  /// A guest gave the note's PDFs another order of pages (the files are the same).
  Future<void> _relayoutPdf(PdfLayoutChange change) async {
    final table = _note.pdfs;
    if (_closed || table == null || !change.fits(table)) return;
    _note
      ..pdfs = table.withLayout(change.layout)
      ..pdfPageCount = change.layout.length;
    _dirty();
  }

  /// A guest moved, added or deleted pages of the PDF. The worker has no PDF editor (that is a native library of the app): the files are never
  /// changed, the note becomes a table of the same file with the new order of pages (a new page is a blank one), which is what a note with several
  /// PDFs is, and what the app shows the same.
  Future<void> _arrangePdf(PageArrangement arrangement) async {
    final n = _note;
    if (_closed || _pdf == null || n.pdfName == null || (n.pdfPageCount ?? 0) != arrangement.from) return;
    final table = n.pdfs ??
        NotePdfs.inOrder([NotePdf(name: n.pdfName!, path: '', sha256: n.pdfSha256 ?? '', pages: arrangement.from)]);
    if (table.layout.length != arrangement.from) return;
    n
      ..pdfs = table.withLayout([for (final i in arrangement.order) i == null ? const PdfPageRef.blank() : table.layout[i]])
      ..pdfPageCount = arrangement.order.length;
    _dirty();
  }

  /// The server says a guest [peer] connected (and is signed in).
  void peerJoined(String peer) {
    if (_closed) return;
    final old = _channels.remove(peer);
    if (old != null) unawaited(old.close());
    late final BridgeChannel channel;
    channel = BridgeChannel(
      peer,
      onSend: (m) => _events.sendFrame(peer, m),
      onClosedHere: () {
        if (identical(_channels[peer], channel)) {
          _channels.remove(peer);
          _guestGone();
        }
        _events.closePeer(peer, 'closed by the host');
      },
    );
    _channels[peer] = channel;
    // (the channel leaves the table when the guest's side is gone: see [peerLeft]; a link closed here is taken out above)
    _transport.connected(channel);
  }

  /// A message from the guest [peer]; false when there is no such guest.
  bool frame(String peer, Uint8List bytes) {
    final c = _channels[peer];
    if (c == null || _closed) return false;
    c.deliver(bytes);
    return true;
  }

  /// The guest's socket closed.
  void peerLeft(String peer) {
    final c = _channels.remove(peer);
    c?.remoteGone();
    if (c != null) _guestGone();
  }

  /// When the last guest has gone the note is written (a moment later: what the guest sent last is still being taken in).
  void _guestGone() {
    if (_channels.isNotEmpty || _closed) return;
    _lastGuestTimer?.cancel();
    _lastGuestTimer = Timer(const Duration(milliseconds: 100), () {
      if (_channels.isEmpty && !_closed) unawaited(flush());
    });
  }

  void _dirty() {
    if (_closed) return;
    final now = clock();
    _dirtySince ??= now;
    final waited = now.difference(_dirtySince!);
    if (_saveTimer != null && waited >= config.saveWithin) return; // it has waited enough: the timer that is set is the one
    _saveTimer?.cancel();
    final left = config.saveWithin - waited;
    _saveTimer = Timer(left < config.saveAfter ? left : config.saveAfter, () => unawaited(flush()));
  }

  /// Writes the note now if there is something that is not written. Never throws: a failed write is told and tried again at the next
  /// change.
  Future<void> flush() {
    _saveTimer?.cancel();
    _saveTimer = null;
    _writing = _writing.then((_) => _write());
    return _writing;
  }

  Future<void> _write() async {
    if (_dirtySince == null) return;
    _dirtySince = null;
    try {
      final bytes = encode();
      final limit = config.maxBytes;
      if (limit != null && bytes.length > limit) {
        _events.error('file_too_large', 'encoded note exceeds max_bytes');
        return;
      }
      final file = File(config.path);
      await file.parent.create(recursive: true);
      final tmp = File('${config.path}.tmp-$pid-${_tmpCounter++}');
      try {
        final handle = await tmp.open(mode: FileMode.write);
        try {
          await handle.writeFrom(bytes);
          await handle.flush();
        } finally {
          await handle.close();
        }
        await tmp.rename(config.path);
      } catch (_) {
        if (tmp.existsSync()) tmp.deleteSync();
        rethrow;
      }
      _events.saved(config.relativePath, bytes.length);
    } catch (e) {
      _dirtySince ??= clock(); // it is still not written
      _events.error('write_failed', 'the note could not be written: $e');
    }
  }

  /// The note as a note file. The pages and the strokes of a page are in the order they arrived, which differs between devices: they are put in order of
  /// their numbers and ids, so that the same note always gives the same file.
  Uint8List encode() {
    final original = _note.strokes;
    _note.strokes = {
      for (final page in original.keys.toList()..sort()) page: ([...original[page]!]..sort((a, b) => a.id.compareTo(b.id))),
    };
    try {
      final p = _parsed;
      final now = clock().toUtc();
      return encodeNoteFile(
        NoteFileParts(
          _note,
          createdAt: p?.createdAt ?? now,
          updatedAt: now,
          pdf: _pdf,
          morePdfs: _morePdfs,
          themeImage: p?.themeImage,
          themeExtension: p?.themeExtension ?? 'png',
          images: {for (final e in _images.entries) e.key: e.value.bytes},
          imageExtensions: {for (final e in _images.entries) e.key: e.value.extension},
          documentImages: p?.documentImages ?? const {},
          ai: p?.ai ?? const [],
          ink: p?.ink ?? InkReadingParts.none,
          audio: p?.audio ?? const [],
          properties: p?.properties ?? const [],
          study: p?.study ?? const {},
        ),
        now: now,
      );
    } finally {
      _note.strokes = original;
    }
  }

  /// Raises an error that nobody catches inside the room's zone (for the tests of what a crash does).
  void crashForTest() => zone.scheduleMicrotask(() => throw StateError('crash for the test'));

  /// Ends the session for everybody, writes the note unless [discard] is true.
  Future<void> close({bool discard = false}) async {
    if (_closed) return;
    _saveTimer?.cancel();
    _lastGuestTimer?.cancel();
    if (discard) {
      _closed = true;
      try {
        await _session.end();
      } catch (_) {
        // (discarding: errors ending the session are ignored)
      }
      for (final c in List.of(_channels.values)) {
        c.remoteGone();
      }
      _channels.clear();
      _session.dispose();
      await _transport.close();
      return;
    }
    try {
      await _session.end();
    } catch (_) {
      // (the note is written all the same)
    }
    _closed = true;
    if (!File(config.path).existsSync()) _dirtySince ??= clock(); // (a note that was only made here is kept)
    await flush();
    for (final c in List.of(_channels.values)) {
      c.remoteGone();
    }
    _channels.clear();
    _session.dispose();
    await _transport.close();
  }
}
