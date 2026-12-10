# flink-protobuf-serde-1-18-test

Self-contained Flink 1.18 streaming jobs that prove
[`flink-protobuf-serde`](../flink-protobuf-serde-1.18) actually serializes protobuf messages on the
operator-to-operator wire and in window state — not just in unit tests.

| Job | What it exercises |
|---|---|
| `Job` | proto records across task boundaries, explicit `ProtoTypeInfo.proto(...)` and `@TypeInfo` on a POJO field; 15 s event-time window, checkpoint every 5 s |
| `SumJob` | `LatLng` as the window aggregate accumulator, declared with explicit `ProtoTypeInfo.proto(LatLng.class)`, checkpointed every 15 s; the source side of the 1.18 → 1.20 migration test |
| `CentroidJob` | POJO accumulator (`IncrementalCentroidAccumulator`) whose `LatLng` field carries `@TypeInfo(ProtoFactory.class)`, checkpointed every 15 s |

`LatLngPojoTest` checks that `LatLng` is not a Flink POJO, so without this library it would fall
back to Kryo.

## The Job

Job.java demonstrates both usage patterns for protobuf serialization in a single pipeline:

```
DataGeneratorSource<LatLng> (explicit ProtoTypeInfo.proto())
  --> map(LatLng -> ProtoJSON string)
  --> map(parse JSON back to LatLng, wrap in PositionEvent)
  --> event-time timestamps from PositionEvent.timestamp
  --> 15 s tumbling windowAll, emit the first PositionEvent of each window
  --> map(format) --> print
```

**Explicit `ProtoTypeInfo.proto()` usage:**
- The source generates one `google.type.LatLng` per second with explicit type info:
  `ProtoTypeInfo.proto(LatLng.class)`

**Annotation-based `@TypeInfo(ProtoFactory.class)` discovery:**
- Second map parses JSON back into `LatLng` and wraps it in a `PositionEvent` POJO
- `PositionEvent` has its `latLng` field annotated with `@TypeInfo(ProtoFactory.class)`, so Flink
  automatically discovers and applies the protobuf serializer to that field

**Output:**
- One line per 15 s window: the first event of the window, formatted with its timestamp

## How serialization is verified

All jobs close the loopholes that can hide serialization failures:

1. **`env.disableOperatorChaining()`** — forces operators into separate tasks. Every record must
   cross a task-to-task exchange via the network serializer. If the serializer round-trip
   corrupted anything, the output would be wrong or the job would crash.

2. **`env.getConfig().disableGenericTypes()`** — makes Flink fail at translation time if any type
   falls back to Kryo. Without this flag, a missing or wrong serializer is silent. With it, any
   type that isn't handled natively throws:

   ```
   UnsupportedOperationException: Generic types have been disabled in the ExecutionConfig
   and type com.google.type.LatLng is treated as a generic type.
   ```

Successful output proves that protobuf records were serialized by `ProtoSerializer.serialize()`
(`Message.toByteArray()`), shipped as bytes, and deserialized by `ProtoSerializer.deserialize()`
(`Parser.parseFrom(byte[])`), with Kryo provably out of the picture.

Expected output of `Job`, one line per 15 s window (the first window is partial). The generator
index, and with it the coordinates, advances by about 15 between lines:

```
Timestamp: 2026-12-09T13:21:33.499Z, {"latitude":48.14,"longitude":17.1}
Timestamp: 2026-12-09T13:21:45.797Z, {"latitude":48.1413,"longitude":17.102600000000002}
Timestamp: 2026-12-09T13:22:00.842Z, {"latitude":48.1428,"longitude":17.105600000000003}
```

Gaps or repetitions in the sequence would be visible directly in the output. `SumJob` prints
the per-minute sum of coordinates and `CentroidJob` their per-minute mean, once per minute.

## Automated route tests

`mvn package` runs positive and negative controls for every way the serializer is wired in, without
executing a job. Each job exposes `build(env, latLngType)`, which `main` and the tests share; with
generic types disabled, a Kryo fallback fails while the graph is built. Every negative differs from
its positive in exactly one route and must fail with
`com.google.type.LatLng is treated as a generic type`.

| Test | Positive control | Negative control |
|---|---|---|
| `UnregisteredRoutesTest` | each job translates with `ProtoTypeInfo.proto(LatLng.class)`; `PositionEvent.latLng` and `IncrementalCentroidAccumulator.sum` resolve to `ProtoTypeInfo` | each job with `TypeInformation.of(LatLng.class)` falls back to Kryo; test-only twins without `@TypeInfo` (`UnannotatedPositionEvent`, `UnannotatedCentroidAccumulator`) fall back to Kryo |

Surefire runs every test class in its own JVM (`reuseForks=false`), as in the 1.19 and 1.20 tests,
where the `pipeline.serialization-config` registration is JVM-wide.

## Running

Toolchain is pinned via `.sdkmanrc` (Java 11, Maven 3.9) — `direnv`/`sdk env` picks it up.

```bash
mvn clean package
mvn exec:exec@run
```

Run another job by overriding the main class, e.g.
`mvn exec:exec@run -Dmain.class=com.michalklempa.flink.protobuf.test.SumJob`.

`env.setParallelism(1)` keeps the generated sequence starting at index 0 and the rate at
exactly one event per second (with higher parallelism the `Long.MAX_VALUE` sequence is split
into per-subtask ranges with large offsets).

The `flink-protobuf-serde` dependency (`1.1.0-1.18`) resolves from Maven Central, so this
project also verifies that the published artifact is consumable. To test unreleased library
changes, run `mvn clean install` in [`../flink-protobuf-serde-1.18`](../flink-protobuf-serde-1.18)
first; the locally installed artifact takes precedence.

`SumJob` is the source side of the 1.18 → 1.20 state migration test, described in
[`flink-protobuf-serde-1-20-test`](../flink-protobuf-serde-1-20-test/README.md#state-migration-from-flink-118-manual-test).
