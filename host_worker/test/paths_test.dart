import 'dart:io';

import 'package:notation_host_worker/src/paths.dart';
import 'package:path/path.dart' as p;
import 'package:test/test.dart';

void main() {
  late Directory dir;
  late RootedPaths paths;

  setUp(() {
    dir = Directory.systemTemp.createTempSync('rooted_');
    paths = RootedPaths('${dir.path}/store');
    Directory('${dir.path}/store/alice').createSync(recursive: true);
  });
  tearDown(() => dir.deleteSync(recursive: true));

  test('a path inside the root is resolved under it', () {
    expect(paths.resolve('alice/notes/a.notation'), p.join(dir.path, 'store', 'alice', 'notes', 'a.notation'));
    expect(paths.resolve('a.notation'), p.join(dir.path, 'store', 'a.notation'));
  });

  test('everything that could leave the root, or is not a plain relative path, is refused', () {
    for (final bad in [
      '',
      '..',
      '../x',
      'a/../../x',
      'a/..',
      'a/./b',
      '/etc/passwd',
      'a//b',
      'a/',
      r'a\..\b',
      'a/b\u0000c',
      'a/\n',
      '${'x' * 256}/a',
      'x/' * 600,
    ]) {
      expect(() => paths.resolve(bad), throwsA(isA<PathRefused>()), reason: bad);
    }
  });

  test('a symbolic link that leads out of the root is refused, one that stays inside is not', () {
    final outside = Directory('${dir.path}/outside')..createSync();
    File('${outside.path}/secret').writeAsStringSync('x');
    Link('${dir.path}/store/alice/out').createSync(outside.path);
    Link('${dir.path}/store/alice/in').createSync('${dir.path}/store/alice');
    Link('${dir.path}/store/alice/file').createSync('${outside.path}/secret');
    expect(() => paths.resolve('alice/out/new'), throwsA(isA<PathRefused>()));
    expect(() => paths.resolve('alice/out'), throwsA(isA<PathRefused>()));
    expect(() => paths.resolve('alice/file'), throwsA(isA<PathRefused>()));
    expect(paths.resolve('alice/in/n.notation'), isNotEmpty);
  });
}
