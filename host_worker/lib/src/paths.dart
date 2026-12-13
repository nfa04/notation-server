import 'dart:io';

import 'package:path/path.dart' as p;

/// A path the server gave that the worker will not touch.
class PathRefused implements Exception {
  final String message;
  const PathRefused(this.message);
  @override
  String toString() => 'PathRefused: $message';
}

/// Turns the relative paths the server names into files under one root, and nothing else: the worker touches no file it was not
/// given, and none outside the root. The server's own store paths are already normalised; this is the second lock.
class RootedPaths {
  final String root;
  RootedPaths(String root) : root = p.normalize(p.absolute(root));

  /// [relative] is `dir/name` with `/` between segments: no empty segment, no `.` or `..`, no backslash, NUL or control character,
  /// not absolute, at most 1024 bytes (255 per segment).
  String resolve(String relative) {
    if (relative.isEmpty || relative.length > 1024) throw const PathRefused('empty or too long path');
    if (relative.startsWith('/') || relative.contains('\\')) throw const PathRefused('not a relative path');
    for (final unit in relative.codeUnits) {
      if (unit < 0x20 || unit == 0x7f) throw const PathRefused('control character in path');
    }
    for (final seg in relative.split('/')) {
      if (seg.isEmpty || seg == '.' || seg == '..') throw const PathRefused('bad path segment');
      if (seg.length > 255) throw const PathRefused('path segment too long');
    }
    final full = p.join(root, p.joinAll(relative.split('/')));
    if (!p.isWithin(root, full)) throw const PathRefused('outside the root');
    _checkLinks(full);
    return full;
  }

  /// A symbolic link below the root must not lead out of it: what exists of the path is resolved and looked at.
  void _checkLinks(String full) {
    final realRoot = Directory(root).existsSync() ? Directory(root).resolveSymbolicLinksSync() : root;
    var probe = full;
    while (!File(probe).existsSync() && !Directory(probe).existsSync() && !FileSystemEntity.isLinkSync(probe)) {
      final up = p.dirname(probe);
      if (up == probe) return;
      probe = up;
    }
    final String real;
    try {
      real = FileSystemEntity.isDirectorySync(probe) ? Directory(probe).resolveSymbolicLinksSync() : File(probe).resolveSymbolicLinksSync();
    } on FileSystemException {
      throw const PathRefused('a link that cannot be followed');
    }
    if (real != realRoot && !p.isWithin(realRoot, real)) throw const PathRefused('a link leads out of the root');
  }
}
