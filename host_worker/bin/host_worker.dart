import 'dart:async';
import 'dart:io';

import 'package:notation_content/core/content_text.dart';
import 'package:notation_host_worker/src/protocol.dart';
import 'package:notation_host_worker/src/worker.dart';

/// `host_worker --root <dir> [--max-frame-bytes N] [--max-rooms N]`
///
/// Speaks framed messages on stdin and stdout (docs/server/worker-protocol.md); everything it says to people goes to stderr, because stdout
/// carries nothing but frames.
Future<void> main(List<String> args) async {
  String? root = Platform.environment['NOTATION_WORKER_ROOT'];
  var maxFrame = defaultMaxFrameBytes;
  var maxRooms = 256;
  for (var i = 0; i < args.length; i++) {
    switch (args[i]) {
      case '--root':
        root = i + 1 < args.length ? args[++i] : null;
      case '--max-frame-bytes':
        maxFrame = int.tryParse(i + 1 < args.length ? args[++i] : '') ?? maxFrame;
      case '--max-rooms':
        maxRooms = int.tryParse(i + 1 < args.length ? args[++i] : '') ?? maxRooms;
      case '--version':
        stdout.writeln('host_worker $workerVersion (protocol $workerProtocolVersion, edit format $editFormatVersion)');
        return;
      default:
        stderr.writeln('unknown argument ${args[i]}');
        exit(64);
    }
  }
  if (root == null || root.isEmpty) {
    stderr.writeln('usage: host_worker --root <store dir> [--max-frame-bytes N] [--max-rooms N]');
    exit(64);
  }
  contentLog = (line) => stderr.writeln(line);
  late final HostWorker worker;
  await runZonedGuarded(
    () async {
      worker = HostWorker(input: stdin, output: stdout, root: root!, maxFrameBytes: maxFrame, maxRooms: maxRooms);
      await worker.run();
    },
    (error, stack) => stderr.writeln('uncaught: $error\n$stack'),
    zoneSpecification: ZoneSpecification(print: (self, parent, zone, line) => stderr.writeln(line)),
  );
  await stdout.flush();
  exit(0);
}
