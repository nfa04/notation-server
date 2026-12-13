# Host worker (Dart)

Runs the app's real session host and note format for transparent accounts, supervised by the Rust server over stdin/stdout.
The protocol is in `docs/server/worker-protocol.md`.

It depends on `packages/notation_content` of the app repository (github.com/nfa04/notation, `ref: main`).
To work against a local checkout, put a `pubspec_overrides.yaml` next to `pubspec.yaml` (it is git-ignored):

```yaml
dependency_overrides:
  notation_content:
    path: /path/to/notes/packages/notation_content
```

```
dart pub get
dart analyze --fatal-infos
dart test
dart build cli -t bin/host_worker.dart -o build/out   # build/out/bundle/bin/host_worker + bundle/lib/libsodium.so
```

(`dart compile exe` does not work: the sodium package has a build hook, and only `dart build cli` bundles its native library.)
