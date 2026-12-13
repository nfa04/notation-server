import 'dart:convert';
import 'dart:math';
import 'dart:typed_data';

import 'package:notation_host_worker/src/protocol.dart';
import 'package:test/test.dart';

void main() {
  group('message envelope', () {
    test('a message with a body reads back as it was written', () {
      final body = Uint8List.fromList(List.generate(1000, (i) => i % 256));
      final m = decodeMessage(encodeMessage({'t': 'frame', 'room': 'r1', 'peer': 'p-1', 'n': 7}, body));
      expect(m.type, 'frame');
      expect(m.str('room'), 'r1');
      expect(m.integer('n'), 7);
      expect(m.header['v'], workerProtocolVersion);
      expect(m.body, body);
    });

    test('a message without a body, and non-ASCII text in the header', () {
      final m = decodeMessage(encodeMessage({'t': 'error', 'message': 'Zürich \u{1F600}'}));
      expect(m.str('message'), 'Zürich \u{1F600}');
      expect(m.body, isEmpty);
    });

    test('what is not a message is refused, never thrown as anything else', () {
      final bad = <Uint8List>[
        Uint8List(0),
        Uint8List.fromList([0, 0, 0]),
        Uint8List.fromList([0, 0, 0, 9, 1]), // header longer than the payload
        Uint8List.fromList([0xff, 0xff, 0xff, 0xff, 1, 2]),
        Uint8List.fromList([0, 0, 0, 2, 0x7b, 0x7d]), // {}: no type
        Uint8List.fromList([0, 0, 0, 3, 0x5b, 0x5d, 0x20]), // []
        Uint8List.fromList([0, 0, 0, 2, 0xc3, 0x28]), // not UTF-8
        Uint8List.fromList(utf8.encode('\u0000\u0000\u0000\u0007{"t":1}')), // type is not a string
        Uint8List.fromList(utf8.encode('\u0000\u0000\u0000\u0009{"t":"x"}')), // no version
      ];
      for (final p in bad) {
        expect(() => decodeMessage(p), throwsA(isA<ProtocolException>()), reason: '$p');
      }
      final header = utf8.encode('{"t":"x","v":99}');
      final future = Uint8List.fromList([0, 0, 0, header.length, ...header]);
      expect(() => decodeMessage(future), throwsA(isA<ProtocolException>()), reason: 'a newer protocol version');
    });

    test('random bytes never throw anything but ProtocolException', () {
      final r = Random(1);
      for (var i = 0; i < 2000; i++) {
        final p = Uint8List.fromList(List.generate(r.nextInt(60), (_) => r.nextInt(256)));
        try {
          decodeMessage(p);
        } on ProtocolException {
          // fine
        }
      }
    });
  });

  group('framing', () {
    Uint8List stream(List<Uint8List> payloads) => Uint8List.fromList([for (final p in payloads) ...frame(p)]);

    test('frames come out whole whatever the chunks are', () {
      final payloads = [for (var i = 0; i < 20; i++) Uint8List.fromList(List.generate(i * 37, (j) => (i + j) % 256))];
      final bytes = stream(payloads);
      for (final chunk in [1, 2, 3, 5, 100, bytes.length]) {
        final d = FrameDecoder();
        final got = <Uint8List>[];
        for (var i = 0; i < bytes.length; i += chunk) {
          for (final ev in d.add(bytes.sublist(i, min(i + chunk, bytes.length)))) {
            got.add((ev as FramePayload).payload);
          }
        }
        expect(got, payloads, reason: 'chunks of $chunk');
        expect(d.inFrame, isFalse);
      }
    });

    test('a frame over the cap is skipped without being kept, and the next one is read', () {
      final d = FrameDecoder(maxBytes: 100);
      final big = Uint8List(5000);
      final small = Uint8List.fromList([1, 2, 3]);
      final bytes = stream([small, big, small]);
      final events = <FrameEvent>[];
      for (var i = 0; i < bytes.length; i += 7) {
        events.addAll(d.add(bytes.sublist(i, min(i + 7, bytes.length))));
      }
      expect(events.length, 3);
      expect((events[0] as FramePayload).payload, small);
      expect((events[1] as FrameTooLarge).length, 5000);
      expect((events[2] as FramePayload).payload, small);
    });

    test('an enormous length is skipped, not allocated', () {
      final d = FrameDecoder(maxBytes: 1000);
      final evs = d.add([0xff, 0xff, 0xff, 0xf0, 1, 2, 3]);
      expect(evs, isEmpty);
      expect(d.inFrame, isTrue);
    });

    test('an empty frame is a frame (and not a message)', () {
      final evs = FrameDecoder().add([0, 0, 0, 0]);
      expect((evs.single as FramePayload).payload, isEmpty);
    });

    test('garbage in the stream gives frames or skips, and never throws', () {
      final r = Random(3);
      final d = FrameDecoder(maxBytes: 4096);
      for (var i = 0; i < 500; i++) {
        d.add(List.generate(r.nextInt(300), (_) => r.nextInt(256)));
      }
    });
  });
}
