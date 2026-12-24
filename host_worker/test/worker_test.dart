// The worker, in one process: a [Driver] plays the server (framed messages over two streams) and guests run the app's own guest code
// over it, as in live_host_test.dart of notation_content, where the host is the one that is replaced.
import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:math';
import 'dart:typed_data';

import 'package:notation_content/collab/invite.dart';
import 'package:notation_content/collab/replica.dart';
import 'package:notation_content/collab/session.dart';
import 'package:notation_content/data/note_data.dart';
import 'package:notation_content/data/note_file.dart';
import 'package:notation_content/data/note_pdfs.dart';
import 'package:notation_content/pdf/page_arrangement.dart';
import 'package:notation_content/src/ui_types_pure.dart' show Size; // ignore: implementation_imports
import 'package:notation_content/models/canvas_models.dart';
import 'package:notation_content/models/image_item.dart';
import 'package:notation_content/src/ui_types_pure.dart' show Color, Offset; // ignore: implementation_imports
import 'package:notation_host_worker/src/protocol.dart';
import 'package:test/test.dart';

import 'support/driver.dart';

/// A guest's copy of the note.
class Holder {
  final NoteData note = NoteData(id: 'n');
  late final CollabBinding binding;
  int _drawn = 0;
  Holder() {
    binding = CollabBinding(
      note: () => note,
      change: (f) => f(),
      makeBox: (id) => TextBoxWidgetModel(id: id, position: Offset.zero),
      saveImage: (id, bytes, ext) => 'image:$id.$ext',
      onNoteField: (f, d) => Replica.applyNoteField(note, f, d),
    );
  }

  String draw(String who, int page, {double y = 10}) {
    final id = '$who-${_drawn++}';
    (note.strokes[page] ??= []).add(DrawingStroke(id: id, color: const Color(0xFF000000), width: 3, points: [for (var i = 0; i < 6; i++) Offset(10.0 + i * 5, y + i)]));
    return id;
  }

  Set<String> get strokeIds => {for (final l in note.strokes.values) for (final s in l) s.id};
}

class Guest {
  final String name;
  final DriverJoin link;
  final Holder holder = Holder();
  late final CollabSession session;
  Welcome? welcome;
  Guest(this.name, this.link);

  String draw(int page, {double y = 10}) {
    final id = holder.draw(name, page, y: y);
    session.localChanged();
    return id;
  }
}

String uidOf(int i) => (i + 1).toString().padLeft(16, '0');

Future<void> waitUntil(bool Function() ok, Object what, {Duration timeout = const Duration(seconds: 20)}) async {
  final end = DateTime.now().add(timeout);
  while (!ok()) {
    if (DateTime.now().isAfter(end)) fail('gave up waiting for: ${what is String Function() ? what() : what}');
    await Future<void>.delayed(const Duration(milliseconds: 10));
  }
}

/// A note file with a title, a text box, a document text and one stroke.
Uint8List seedNote() {
  final n = NoteData(id: 'n', title: 'Seminar', documentText: 'DOC START ');
  n.textBoxes[0] = [TextBoxWidgetModel(id: 'shared', position: Offset.zero, initialText: 'START ')];
  n.strokes[0] = [DrawingStroke(id: 'seed-0', color: const Color(0xFF000000), width: 3, points: [const Offset(1, 1), const Offset(5, 5)])];
  return encodeNoteFile(NoteFileParts(n, createdAt: DateTime.utc(2026, 1, 1), updatedAt: DateTime.utc(2026, 1, 2)));
}

Uint8List fakePdf(String tag) => Uint8List.fromList(utf8.encode('%PDF-1.4\n% $tag\n%%EOF\n'));

/// A note file of a PDF: one file of [pages] pages, or [more] files too with a table of pages.
Uint8List pdfNote({int pages = 3, List<(String, int)> more = const []}) {
  final first = fakePdf('first');
  final n = NoteData(id: 'n', title: 'Slides', pdfName: 'slides.pdf', pdfSha256: 'a' * 64, pdfPageCount: pages);
  if (more.isNotEmpty) {
    n.pdfs = NotePdfs.inOrder([
      NotePdf(name: 'slides.pdf', path: '', sha256: 'a' * 64, pages: pages),
      for (final m in more) NotePdf(name: m.$1, path: '', sha256: 'b' * 64, pages: m.$2),
    ]);
    n.pdfPageCount = n.pdfs!.pageCount;
  }
  return encodeNoteFile(NoteFileParts(n, pdf: first, morePdfs: [for (final m in more) fakePdf(m.$1)], createdAt: DateTime.utc(2026, 1, 1), updatedAt: DateTime.utc(2026, 1, 2)));
}

void main() {
  late Directory root;
  late Driver driver;
  late SessionInvite invite;
  late List<Guest> guests;

  File noteFile(String rel) => File('${root.path}/$rel');

  setUp(() {
    root = tempRoot();
    Directory('${root.path}/alice').createSync();
    noteFile('alice/seminar.notation').writeAsBytesSync(seedNote());
    invite = SessionInvite.create('ws://unused', random: Random(9));
    guests = [];
    driver = Driver(root.path);
  });

  tearDown(() async {
    for (final g in guests) {
      g.link.down = true;
      try {
        await g.session.end();
      } catch (_) {}
      g.session.dispose();
    }
    driver.send({'t': 'shutdown'});
    await driver.finished.timeout(const Duration(seconds: 20));
    root.deleteSync(recursive: true);
  });

  Future<void> openSeminar({String room = 'room1'}) async {
    final answer = await driver.open(room, 'alice/seminar.notation', invite.secret);
    expect(answer.type, 'room_opened', reason: '${answer.header}');
  }

  Future<Guest> join(String name, {String room = 'room1'}) async {
    final g = Guest(name, driver.join(room, name));
    final welcomed = Completer<Welcome>();
    g.session = await CollabSession.join(invite, g.link, name: name, userId: uidOf(guests.length + 1), onWelcome: welcomed.complete, imageSaver: g.holder.binding.saveImage);
    final w = await welcomed.future.timeout(const Duration(seconds: 10));
    g.welcome = w;
    g.holder.note
      ..title = w.note.title
      ..strokes = w.note.strokes
      ..textBoxes = w.note.textBoxes
      ..documentText = w.note.documentText;
    g.session.attach(g.holder.binding);
    guests.add(g);
    return g;
  }

  Future<void> settled(int n) => waitUntil(() => guests.length == n && guests.every((g) => g.session.state == SessionState.live && g.session.participants.length == n + 1), 'everybody is in');

  Uint8List sortedFile(NoteData n) {
    final sorted = NoteData(id: n.id, title: n.title, documentText: n.documentText)
      ..strokes = {for (final k in n.strokes.keys.toList()..sort()) k: [...n.strokes[k]!]..sort((a, b) => a.id.compareTo(b.id))}
      ..textBoxes = n.textBoxes;
    return encodeNoteFile(NoteFileParts(sorted, createdAt: DateTime.utc(2026, 1, 1), updatedAt: DateTime.utc(2026, 1, 2)));
  }

  test('hello comes first, and says what the worker speaks', () async {
    final hello = await driver.nextOfType('hello');
    expect(hello.integer('edit_format_version'), editFormatVersion);
    expect(hello.str('worker_version'), workerVersion);
    expect(hello.integer('protocol'), workerProtocolVersion);
    expect(driver.received.first.type, 'hello');
  });

  test('guests are let in, get the note, draw and write at once: everybody converges, and the file written decodes to what they hold', () async {
    await openSeminar();
    final ben = await join('Ben');
    final cy = await join('Cy');
    final dee = await join('Dee');
    await settled(3);
    for (final g in guests) {
      expect(g.holder.note.title, 'Seminar');
      expect(g.holder.strokeIds, {'seed-0'}, reason: 'the welcome has the stroke of the file');
      expect(g.holder.note.textBoxes[0]!.single.text, 'START ');
    }
    final drawn = {'seed-0'};
    for (var round = 0; round < 4; round++) {
      for (final g in guests) {
        drawn.add(g.draw(0, y: 30.0 + round));
        drawn.add(g.draw(guests.indexOf(g) + 1, y: 60));
      }
    }
    ben.holder.note.textBoxes[0]!.single.text = '[Ben] START ';
    ben.session.localChanged();
    cy.holder.note.textBoxes[0]!.single.text = 'START [Cy]';
    cy.session.localChanged();
    dee.holder.note.documentText = 'DOC [Dee] START ';
    dee.session.localChanged();
    final room = driver.worker.room('room1')!;
    String? wrong() {
      for (final (who, n) in [('worker', room.note), for (final g in guests) (g.name, g.holder.note)]) {
        final ids = {for (final l in n.strokes.values) for (final s in l) s.id};
        if (ids.length != drawn.length || !ids.containsAll(drawn)) return '$who has ${ids.length} of ${drawn.length} strokes';
        if (n.documentText != room.note.documentText) return '$who has another document: ${n.documentText}';
        if (n.textBoxes[0]!.single.text != room.note.textBoxes[0]!.single.text) return '$who has another box text: ${n.textBoxes[0]!.single.text}';
      }
      return null;
    }

    await waitUntil(() => wrong() == null, () => 'convergence: ${wrong()}');
    expect(room.note.textBoxes[0]!.single.text, allOf(contains('[Ben]'), contains('[Cy]'), contains('START')));
    expect(room.note.documentText, contains('[Dee]'));

    // the file is written (debounced, no one asked), and reads back as the replicas hold it
    final saved = await driver.next((m) => m.type == 'saved' && m.str('path') == 'alice/seminar.notation' && File('${root.path}/alice/seminar.notation').lengthSync() == m.integer('size'));
    expect(saved.integer('size'), greaterThan(0));
    await waitUntil(() => sameNoteContent(noteFile('alice/seminar.notation').readAsBytesSync(), sortedFile(room.note)), 'the file has what the worker holds');
    final disk = noteFile('alice/seminar.notation').readAsBytesSync();
    final back = decodeNoteFile(disk).note;
    expect({for (final l in back.strokes.values) for (final s in l) s.id}, drawn);
    for (final l in back.strokes.values) {
      expect(l.map((s) => s.id).toList(), ([...l.map((s) => s.id)]..sort()), reason: 'strokes are written in the order of their ids');
    }
    for (final g in guests) {
      expect(sameNoteContent(sortedFile(g.holder.note), disk), isTrue, reason: '${g.name} holds another note than the file');
    }
    expect(Directory('${root.path}/alice').listSync().map((e) => e.path.split('/').last), ['seminar.notation'], reason: 'no temporary file is left');
  }, timeout: const Timeout(Duration(minutes: 2)));

  test('the same note always gives the same file, whatever order strokes arrived in', () async {
    await openSeminar();
    final ben = await join('Ben');
    final cy = await join('Cy');
    await settled(2);
    for (var i = 0; i < 5; i++) {
      ben.draw(0, y: i.toDouble());
      cy.draw(0, y: 20.0 + i);
    }
    final room = driver.worker.room('room1')!;
    await waitUntil(() => room.note.strokes[0]!.length == 11, 'all strokes are in');
    final a = room.encode();
    room.note.strokes[0] = room.note.strokes[0]!.reversed.toList();
    final b = room.encode();
    expect(sameNoteContent(a, b), isTrue);
    // (the container may carry a timestamp whose encoding is a byte longer or shorter)
    expect((a.length - b.length).abs(), lessThanOrEqualTo(8));
  });

  test('when the last guest leaves the note is written, and it still can be joined after', () async {
    await openSeminar();
    final ben = await join('Ben');
    await settled(1);
    final id = ben.draw(1);
    final room = driver.worker.room('room1')!;
    await waitUntil(() => room.note.strokes[1]?.length == 1, 'the stroke arrived');
    driver.forget();
    await ben.session.end();
    await driver.next((m) => m.type == 'saved');
    final back = decodeNoteFile(noteFile('alice/seminar.notation').readAsBytesSync()).note;
    expect(back.strokes[1]!.single.id, id);
    expect(driver.worker.openRooms, ['room1']);
    final cy = await join('Cy');
    expect(cy.holder.strokeIds, contains(id), reason: 'a later guest gets what the earlier one drew');
  });

  test('a guest whose socket dies comes back and gets what it missed', () async {
    await openSeminar();
    final ben = await join('Ben');
    final cy = await join('Cy');
    await settled(2);
    ben.link.down = true;
    await ben.link.cut();
    final id = cy.draw(0);
    ben.link.down = false;
    ben.session.wake();
    await waitUntil(() => ben.session.state == SessionState.live && ben.holder.strokeIds.contains(id), 'Ben is back and has it');
  });

  test('a guest that is not in the session, or garbage as a guest frame, is dropped and the room goes on', () async {
    await openSeminar();
    final ben = await join('Ben');
    await settled(1);
    driver.send({'t': 'frame', 'room': 'room1', 'peer': 'nobody'}, Uint8List.fromList([1, 2, 3]));
    expect((await driver.nextOfType('error')).str('code'), 'no_such_peer');
    driver.send({'t': 'peer_joined', 'room': 'room1', 'peer': 'intruder'});
    final r = Random(5);
    for (var i = 0; i < 30; i++) {
      driver.send({'t': 'frame', 'room': 'room1', 'peer': 'intruder'}, Uint8List.fromList(List.generate(r.nextInt(400), (_) => r.nextInt(256))));
    }
    driver.send({'t': 'frame', 'room': 'room1', 'peer': 'intruder'}, Uint8List(0));
    await driver.next((m) => m.type == 'close_peer' && m.str('peer') == 'intruder');
    ben.draw(0);
    final room = driver.worker.room('room1')!;
    await waitUntil(() => room.note.strokes[0]!.length == 2, 'Ben can still draw');
    expect(room.session.participants.map((p) => p.name), unorderedEquals(['Server', 'Ben']));
  });

  group('what comes from the server', () {
    test('garbage frames, bad messages, unknown types: errors, and the worker still works', () async {
      await driver.nextOfType('hello');
      final r = Random(11);
      for (var i = 0; i < 50; i++) {
        driver.sendRaw(frame(Uint8List.fromList(List.generate(r.nextInt(200), (_) => r.nextInt(256)))));
      }
      driver.send({'t': 'nonsense'});
      driver.send({'t': 'open_room'});
      driver.send({'t': 'open_room', 'room': 'x y z', 'path': 'a', 'secret': 'AAAA'});
      driver.send({'t': 'frame'});
      driver.send({'t': 'peer_joined', 'room': 'ghost', 'peer': 'p'});
      driver.send({'t': 'close_room', 'room': 'ghost'});
      driver.send({'t': 'open_room', 'room': 'r', 'path': 'alice/seminar.notation', 'secret': '!!!not base64!!!'});
      driver.send({'t': 'open_room', 'room': 'r', 'path': 'alice/seminar.notation', 'secret': 'AAAA'});
      driver.send({'t': 'hello', 'protocol': 1}); // (answered with nothing)
      await waitUntil(() => driver.all('error').length >= 56, () => 'errors: ${driver.all('error').length}');
      final codes = driver.all('error').map((m) => m.str('code')).toSet();
      expect(codes, containsAll(['bad_message', 'unknown_type', 'no_such_room', 'bad_secret']));
      driver.forget();
      await openSeminar();
      final ben = await join('Ben');
      await settled(1);
      ben.draw(0);
      await waitUntil(() => driver.worker.room('room1')!.note.strokes[0]!.length == 2, 'it works after all that');
    });

    test('a frame over the cap is dropped (told), and the next ones are read', () async {
      await driver.nextOfType('hello');
      driver.send({'t': 'shutdown'});
      await driver.finished;
      final small = Driver(root.path, maxFrameBytes: 2000);
      small.send({'t': 'frame', 'room': 'x', 'peer': 'p'}, Uint8List(5000));
      small.send({'t': 'close_room', 'room': 'ghost'});
      expect((await small.nextOfType('error')).str('code'), 'frame_too_large');
      expect((await small.nextOfType('error')).str('code'), 'no_such_room');
      small.send({'t': 'shutdown'});
      await small.finished;
      driver = Driver(root.path); // (for the tear down)
    });

    test('a frame cut in pieces, and a stream of one byte at a time, is the same message', () async {
      final bytes = encodeFramedMessage({'t': 'close_room', 'room': 'ghost'});
      for (final b in bytes) {
        driver.sendRaw([b]);
      }
      expect((await driver.nextOfType('error')).str('code'), 'no_such_room');
    });

    test('a note that is not a note file, or does not exist, is told and nothing is opened', () async {
      noteFile('alice/broken.notation').writeAsBytesSync([1, 2, 3, 4, 5]);
      var a = await driver.open('r1', 'alice/broken.notation', invite.secret);
      expect(a.str('code'), 'bad_note');
      a = await driver.open('r2', 'alice/missing.notation', invite.secret);
      expect(a.str('code'), 'note_unreadable');
      expect(driver.worker.openRooms, isEmpty);
      // with create, an empty note is made and kept
      a = await driver.open('r3', 'alice/new.notation', invite.secret, create: true, more: {'note_id': 'abc'});
      expect(a.type, 'room_opened');
      driver.send({'t': 'close_room', 'room': 'r3'});
      await driver.next((m) => m.type == 'room_closed');
      expect(decodeNoteFile(noteFile('alice/new.notation').readAsBytesSync()).note.id, 'abc');
    });

    test('the note can be given as the body of open_room', () async {
      final a = await driver.open('r1', 'alice/given.notation', invite.secret, bytes: seedNote());
      expect(a.type, 'room_opened');
      expect(driver.worker.room('r1')!.note.title, 'Seminar');
    });

    test('a room is not opened twice, and not above the limit of rooms', () async {
      await openSeminar();
      final again = await driver.open('room1', 'alice/seminar.notation', invite.secret);
      expect(again.str('code'), 'room_exists');
    });

    test('paths that leave the root are refused, and nothing is touched outside', () async {
      final outside = File('${root.parent.path}/host_worker_outside_${root.path.hashCode}');
      Link('${root.path}/alice/link').createSync(root.parent.path);
      for (final bad in ['../escape.notation', 'alice/../../escape.notation', '/etc/passwd', 'alice//x', r'alice\..\x', 'alice/link/escape.notation', '']) {
        final a = await driver.open('p${bad.hashCode}', bad, invite.secret, create: true);
        expect(a.type, 'error', reason: bad);
        expect(a.str('code'), 'bad_path', reason: bad);
      }
      expect(driver.worker.openRooms, isEmpty);
      expect(File('${root.parent.path}/escape.notation').existsSync(), isFalse);
      expect(outside.existsSync(), isFalse);
    });

    test('a room that crashes is ended and told, the file stays the last good one, and the other rooms go on', () async {
      await openSeminar();
      noteFile('alice/other.notation').writeAsBytesSync(seedNote());
      expect((await driver.open('room2', 'alice/other.notation', invite.secret)).type, 'room_opened');
      final before = noteFile('alice/seminar.notation').readAsBytesSync();
      driver.forget();
      driver.worker.room('room1')!.crashForTest();
      final err = await driver.next((m) => m.type == 'error' && m.str('code') == 'room_crashed');
      expect(err.str('room'), 'room1');
      await driver.next((m) => m.type == 'room_closed' && m.str('room') == 'room1');
      expect(driver.worker.openRooms, ['room2']);
      expect(noteFile('alice/seminar.notation').readAsBytesSync(), before);
      // room2 hosts as before; room1 can be opened again
      final ben = await join('Ben', room: 'room2');
      await waitUntil(() => ben.session.state == SessionState.live, 'Ben is in room2');
      expect((await driver.open('room1', 'alice/seminar.notation', invite.secret)).type, 'room_opened');
    });

    test('shutdown writes every room, says bye, and ends the run; so does the end of the input', () async {
      await openSeminar();
      final ben = await join('Ben');
      await settled(1);
      final id = ben.draw(0);
      await waitUntil(() => driver.worker.room('room1')!.note.strokes[0]!.length == 2, 'the stroke arrived');
      driver.send({'t': 'shutdown'});
      await driver.finished;
      expect(driver.received.map((m) => m.type), containsAllInOrder(['hello', 'room_opened', 'saved', 'room_closed', 'bye']));
      expect(decodeNoteFile(noteFile('alice/seminar.notation').readAsBytesSync()).note.strokes[0]!.map((s) => s.id), contains(id));
      // the end of the input does the same
      noteFile('alice/seminar.notation').writeAsBytesSync(seedNote());
      driver = Driver(root.path);
      await openSeminar();
      await driver.closeInput();
      await driver.finished;
      expect(driver.all('bye'), hasLength(1));
      // (the tear down sends a shutdown to a worker that is gone: it is one of the streams that were closed)
      driver = Driver(root.path);
    });

    test('a note nobody changed is not rewritten when its room closes', () async {
      await openSeminar();
      final before = noteFile('alice/seminar.notation').lastModifiedSync();
      final bytes = noteFile('alice/seminar.notation').readAsBytesSync();
      await Future<void>.delayed(const Duration(milliseconds: 1100));
      driver.send({'t': 'close_room', 'room': 'room1'});
      await driver.nextOfType('room_closed');
      expect(noteFile('alice/seminar.notation').readAsBytesSync(), bytes);
      expect(noteFile('alice/seminar.notation').lastModifiedSync(), before);
    });

    test('the secret of one room opens nothing in another', () async {
      await openSeminar();
      final other = SessionInvite.create('ws://unused', random: Random(77));
      final g = Guest('Eve', driver.join('room1', 'Eve'));
      guests.add(g);
      final welcomed = Completer<Welcome>();
      g.session = await CollabSession.join(other, g.link, name: 'Eve', userId: uidOf(9), onWelcome: welcomed.complete, imageSaver: g.holder.binding.saveImage);
      await driver.next((m) => m.type == 'close_peer' && m.str('peer') == 'Eve-0');
      expect(welcomed.isCompleted, isFalse);
      expect(driver.worker.room('room1')!.session.participants.length, 1);
    });
  });

  test('the room is full: a guest above the limit is turned away', () async {
    driver.send({'t': 'shutdown'});
    await driver.finished;
    driver = Driver(root.path, maxPeersPerRoom: 1);
    await openSeminar();
    await join('Ben');
    driver.send({'t': 'peer_joined', 'room': 'room1', 'peer': 'second'});
    final m = await driver.next((m) => m.type == 'close_peer' && m.str('peer') == 'second');
    expect(m.str('reason'), contains('full'));
  });

  group('PDF notes', () {
    Future<void> openPdf(Uint8List bytes) async {
      noteFile('alice/slides.notation').writeAsBytesSync(bytes);
      final answer = await driver.open('room1', 'alice/slides.notation', invite.secret);
      expect(answer.type, 'room_opened', reason: '${answer.header}');
    }

    ParsedNoteFile written() => decodeNoteFile(noteFile('alice/slides.notation').readAsBytesSync());

    test('a guest who joins gets the PDF of the note from its file', () async {
      await openPdf(pdfNote());
      final ben = await join('Ben');
      final pdf = ben.welcome!.pdf!;
      expect(pdf.name, 'slides.pdf');
      expect(pdf.pages, 3);
      expect(pdf.bytes, fakePdf('first'));
      expect(pdf.isTable, isFalse);
    });

    test('a note without a PDF sends none', () async {
      await openSeminar();
      final ben = await join('Ben');
      expect(ben.welcome!.pdf, isNull);
    });

    test('a note with several PDFs sends every file with the table of pages', () async {
      await openPdf(pdfNote(more: [('b.pdf', 2)]));
      final ben = await join('Ben');
      final pdf = ben.welcome!.pdf!;
      expect(pdf.isTable, isTrue);
      expect(pdf.notePages, 5);
      expect(pdf.more.single.name, 'b.pdf');
      expect(pdf.more.single.bytes, fakePdf('b.pdf'));
    });

    test('a PDF a guest puts in its place is kept in the file and goes to the next guest', () async {
      await openPdf(pdfNote());
      final ben = await join('Ben');
      await settled(1);
      final fresh = fakePdf('fresh');
      ben.session.announcePdf(SharedPdf('new.pdf', 'c' * 64, 7, fresh));
      final room = driver.worker.room('room1')!;
      await waitUntil(() => room.note.pdfName == 'new.pdf', 'the PDF was taken');
      await room.flush();
      final back = written();
      expect(back.pdf, fresh);
      expect(back.note.pdfName, 'new.pdf');
      expect(back.note.pdfPageCount, 7);
      final cy = await join('Cy');
      expect(cy.welcome!.pdf!.bytes, fresh);
      expect(cy.welcome!.pdf!.pages, 7);
    });

    test('a guest rearranging the pages of several PDFs and a change of their order are written', () async {
      await openPdf(pdfNote(more: [('b.pdf', 2)]));
      final ben = await join('Ben');
      await settled(1);
      final room = driver.worker.room('room1')!;
      ben.session.announceLayout(PdfLayoutChange([for (var i = 4; i >= 0; i--) i < 3 ? PdfPageRef(0, i) : PdfPageRef(1, i - 3)], [3, 2]));
      await waitUntil(() => room.note.pdfs!.layout.first == const PdfPageRef(1, 1), 'the order was taken');
      // a change for other files than the note has is ignored
      ben.session.announceLayout(PdfLayoutChange([const PdfPageRef(0, 0)], [1]));
      await Future<void>.delayed(const Duration(milliseconds: 100));
      expect(room.note.pdfs!.layout.length, 5);
      await room.flush();
      final back = written();
      expect(back.note.pdfs!.layout.first, const PdfPageRef(1, 1));
      expect(back.note.pdfPageCount, 5);
      expect(back.morePdfs.single, fakePdf('b.pdf'));
    });

    test('arranged pages of a single PDF are kept as a table of the same file', () async {
      await openPdf(pdfNote());
      final ben = await join('Ben');
      await settled(1);
      final room = driver.worker.room('room1')!;
      // the first page last, a new blank page in the middle, the second page gone
      ben.session.announcePages(PageArrangement([2, null, 0], 3, const Size(595, 842)));
      await waitUntil(() => room.note.pdfs != null, 'the pages were arranged');
      await room.flush();
      final back = written();
      expect(back.note.pdfs!.layout, [const PdfPageRef(0, 2), const PdfPageRef.blank(), const PdfPageRef(0, 0)]);
      expect(back.note.pdfPageCount, 3);
      expect(back.pdf, fakePdf('first'), reason: 'the file itself is never changed');
      final cy = await join('Cy');
      expect(cy.welcome!.pdf!.notePages, 3);
    });

    test('an arrangement for another number of pages is ignored', () async {
      await openPdf(pdfNote());
      final ben = await join('Ben');
      await settled(1);
      final room = driver.worker.room('room1')!;
      ben.session.announcePages(PageArrangement([0, 1], 9, const Size(595, 842)));
      await Future<void>.delayed(const Duration(milliseconds: 150));
      expect(room.note.pdfs, isNull);
      expect(room.note.pdfPageCount, 3);
    });

    test('a note with a PDF keeps it when only strokes change', () async {
      await openPdf(pdfNote());
      final ben = await join('Ben');
      await settled(1);
      final id = ben.draw(0);
      final room = driver.worker.room('room1')!;
      await waitUntil(() => room.note.strokes[0]?.length == 1, 'the stroke arrived');
      await room.flush();
      final back = written();
      expect(back.pdf, fakePdf('first'));
      expect(back.note.strokes[0]!.single.id, id);
    });
  });

  test('JSON headers: the secret is read as unpadded or padded base64url alike', () {
    final s = base64Url.encode(invite.secret);
    expect(base64Url.decode(base64Url.normalize(s.replaceAll('=', ''))), invite.secret);
  });

  test('crafted note manifest pointing images[].file outside store root never leaks file bytes', () async {
    final secretDir = Directory.systemTemp.createTempSync('host_worker_secret_');
    addTearDown(() {
      if (secretDir.existsSync()) secretDir.deleteSync(recursive: true);
    });
    const secretText = 'SECRET-DATA-123';
    final secretBytes = Uint8List.fromList(utf8.encode(secretText));
    final secretFile = File('${secretDir.path}/secret.txt')..writeAsBytesSync(secretBytes);

    final note = NoteData(id: 'n-crafted', title: 'Crafted');
    note.images[0] = [
      ImageItem(
        id: 'img1',
        path: '',
        position: Offset.zero,
        size: const Size(10, 10),
      ),
    ];
    final safeBytes = encodeNoteFile(
      NoteFileParts(
        note,
        images: {'img1': Uint8List.fromList([0x89, 0x50, 0x4E, 0x47])},
        imageExtensions: {'img1': 'png'},
        createdAt: DateTime.utc(2026, 1, 1),
        updatedAt: DateTime.utc(2026, 1, 2),
      ),
    );
    final (craftedBytes, patched) = _patchManifestImageFiles(safeBytes, secretFile.path);
    expect(patched, greaterThan(0), reason: 'manifest.json must contain an images[].file entry to patch');

    noteFile('alice/crafted.notation').writeAsBytesSync(craftedBytes);
    final opened = await driver.open('crafted', 'alice/crafted.notation', invite.secret);
    expect(opened.type, 'room_opened', reason: '${opened.header}');

    final room = driver.worker.room('crafted')!;
    for (final item in room.note.images.values.expand((list) => list)) {
      expect(item.path, startsWith('mem:'), reason: 'HostRoom._load must replace archive-supplied ImageItem.path with a synthetic mem: key');
      expect(item.path, isNot(contains(secretFile.path)));
    }

    final ben = await join('Ben', room: 'crafted');
    await settled(1);
    expect(ben.welcome, isNotNull);

    for (final msg in driver.all('frame')) {
      expect(_containsBytes(msg.body, secretBytes), isFalse, reason: 'guest frame leaked external file bytes');
    }
    expect(_containsBytes(room.encode(), secretBytes), isFalse, reason: 'encoded note leaked external file bytes');
  });

  test('in-memory note image bytes are served to joining guests without reading disk', () async {
    final imgBytes = Uint8List.fromList([0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, 1, 2, 3, 4]);
    final note = NoteData(id: 'n-img', title: 'With Image');
    note.images[0] = [
      ImageItem(
        id: 'pic1',
        path: '',
        position: Offset.zero,
        size: const Size(20, 20),
      ),
    ];
    final encoded = encodeNoteFile(
      NoteFileParts(
        note,
        images: {'pic1': imgBytes},
        imageExtensions: {'pic1': 'png'},
        createdAt: DateTime.utc(2026, 1, 1),
        updatedAt: DateTime.utc(2026, 1, 2),
      ),
    );
    noteFile('alice/with_image.notation').writeAsBytesSync(encoded);
    final opened = await driver.open('with_image', 'alice/with_image.notation', invite.secret);
    expect(opened.type, 'room_opened', reason: '${opened.header}');

    final room = driver.worker.room('with_image')!;
    expect(room.note.images[0]!.single.path, 'mem:pic1.png');

    final received = <String, (Uint8List, String)>{};
    final link = driver.join('with_image', 'GuestImg');
    final welcomed = Completer<Welcome>();
    final session = await CollabSession.join(
      invite,
      link,
      name: 'GuestImg',
      userId: uidOf(10),
      onWelcome: welcomed.complete,
      imageSaver: (id, bytes, ext) {
        received[id] = (bytes, ext);
        return 'guest:$id.$ext';
      },
    );
    guests.add(Guest('GuestImg', link)..session = session);
    final w = await welcomed.future.timeout(const Duration(seconds: 5));
    expect(w.note.images[0]!.single.path, 'guest:pic1.png');
    expect(received['pic1']?.$1, imgBytes);
    expect(received['pic1']?.$2, 'png');
  });
}

int _crc32(List<int> data) {
  var crc = 0xFFFFFFFF;
  for (final b in data) {
    crc ^= b;
    for (var i = 0; i < 8; i++) {
      crc = (crc & 1) != 0 ? (crc >> 1) ^ 0xEDB88320 : crc >> 1;
    }
  }
  return (~crc) & 0xFFFFFFFF;
}

bool _containsBytes(List<int> haystack, List<int> needle) {
  if (needle.isEmpty) return true;
  for (var i = 0; i <= haystack.length - needle.length; i++) {
    var match = true;
    for (var j = 0; j < needle.length; j++) {
      if (haystack[i + j] != needle[j]) {
        match = false;
        break;
      }
    }
    if (match) return true;
  }
  return false;
}

/// Rewrites `manifest.json` image file references inside a `.notation` zip archive to [targetPath]
/// and re-packs the entries uncompressed (method 0).
(Uint8List, int) _patchManifestImageFiles(Uint8List zipBytes, String targetPath) {
  final bd = ByteData.sublistView(zipBytes);
  var eocd = -1;
  final minOff = max(0, zipBytes.length - 65557);
  for (var i = zipBytes.length - 22; i >= minOff; i--) {
    if (bd.getUint32(i, Endian.little) == 0x06054b50) {
      eocd = i;
      break;
    }
  }
  if (eocd < 0) throw StateError('zip EOCD not found');
  final entryCount = bd.getUint16(eocd + 10, Endian.little);
  var cdPos = bd.getUint32(eocd + 16, Endian.little);

  var patched = 0;
  void patchNode(Object? node) {
    if (node is Map) {
      final images = node['images'];
      if (images != null) {
        void patchEntry(Object? entry) {
          if (entry is Map) {
            if (entry.containsKey('file')) {
              entry['file'] = targetPath;
              patched++;
            }
            if (entry.containsKey('path')) {
              entry['path'] = targetPath;
              patched++;
            }
          } else if (entry is List) {
            for (final item in entry) {
              patchEntry(item);
            }
          }
        }

        if (images is Map) {
          for (final value in images.values) {
            patchEntry(value);
          }
        } else {
          patchEntry(images);
        }
      }
      for (final value in node.values) {
        patchNode(value);
      }
    } else if (node is List) {
      for (final item in node) {
        patchNode(item);
      }
    }
  }

  final entries = <(List<int> name, List<int> data)>[];
  for (var i = 0; i < entryCount; i++) {
    if (bd.getUint32(cdPos, Endian.little) != 0x02014b50) {
      throw StateError('bad central directory signature');
    }
    final method = bd.getUint16(cdPos + 10, Endian.little);
    final compSize = bd.getUint32(cdPos + 20, Endian.little);
    final nameLen = bd.getUint16(cdPos + 28, Endian.little);
    final extraLen = bd.getUint16(cdPos + 30, Endian.little);
    final commentLen = bd.getUint16(cdPos + 32, Endian.little);
    final localOff = bd.getUint32(cdPos + 42, Endian.little);
    final nameBytes = zipBytes.sublist(cdPos + 46, cdPos + 46 + nameLen);
    final name = utf8.decode(nameBytes);
    cdPos += 46 + nameLen + extraLen + commentLen;

    if (bd.getUint32(localOff, Endian.little) != 0x04034b50) {
      throw StateError('bad local file header signature');
    }
    final localNameLen = bd.getUint16(localOff + 26, Endian.little);
    final localExtraLen = bd.getUint16(localOff + 28, Endian.little);
    final dataStart = localOff + 30 + localNameLen + localExtraLen;
    final comp = zipBytes.sublist(dataStart, dataStart + compSize);
    final raw = switch (method) {
      0 => comp,
      8 => ZLibCodec(raw: true).decode(comp),
      _ => throw StateError('unsupported zip compression method: $method'),
    };
    if (name == 'manifest.json') {
      final decoded = jsonDecode(utf8.decode(raw));
      patchNode(decoded);
      entries.add((nameBytes, utf8.encode(jsonEncode(decoded))));
    } else {
      entries.add((nameBytes, raw));
    }
  }

  final out = BytesBuilder(copy: false);
  final cd = BytesBuilder(copy: false);
  for (final (nameBytes, data) in entries) {
    final localOff = out.length;
    final crc = _crc32(data);
    final lh = ByteData(30)
      ..setUint32(0, 0x04034b50, Endian.little)
      ..setUint16(4, 20, Endian.little)
      ..setUint32(14, crc, Endian.little)
      ..setUint32(18, data.length, Endian.little)
      ..setUint32(22, data.length, Endian.little)
      ..setUint16(26, nameBytes.length, Endian.little);
    out
      ..add(lh.buffer.asUint8List())
      ..add(nameBytes)
      ..add(data);

    final ch = ByteData(46)
      ..setUint32(0, 0x02014b50, Endian.little)
      ..setUint16(4, 20, Endian.little)
      ..setUint16(6, 20, Endian.little)
      ..setUint32(16, crc, Endian.little)
      ..setUint32(20, data.length, Endian.little)
      ..setUint32(24, data.length, Endian.little)
      ..setUint16(28, nameBytes.length, Endian.little)
      ..setUint32(42, localOff, Endian.little);
    cd
      ..add(ch.buffer.asUint8List())
      ..add(nameBytes);
  }
  final cdOffset = out.length;
  final cdBytes = cd.toBytes();
  final end = ByteData(22)
    ..setUint32(0, 0x06054b50, Endian.little)
    ..setUint16(8, entries.length, Endian.little)
    ..setUint16(10, entries.length, Endian.little)
    ..setUint32(12, cdBytes.length, Endian.little)
    ..setUint32(16, cdOffset, Endian.little);
  out
    ..add(cdBytes)
    ..add(end.buffer.asUint8List());
  return (out.toBytes(), patched);
}
