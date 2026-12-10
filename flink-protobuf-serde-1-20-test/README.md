# flink-protobuf-serde-1-20-test

The same jobs as [`flink-protobuf-serde-1-18-test`](../flink-protobuf-serde-1-18-test) and
[`flink-protobuf-serde-1-19-test`](../flink-protobuf-serde-1-19-test), run on Flink 1.20 against
the 1.20 build of [`flink-protobuf-serde`](../flink-protobuf-serde-1.20) (`1.1.0-1.20`). They prove
that the library serializes protobuf messages on the operator-to-operator wire and in keyed/window
state, and that the FLIP-398 `pipeline.serialization-config` route registers the serializer
globally on 1.20.

| Job | What it exercises |
|---|---|
| `Job` | proto records across task boundaries; source built with plain `TypeInformation.of(LatLng.class)`, no `ProtoTypeInfo.proto(...)` anywhere; 15 s event-time window, checkpoint every 5 s |
| `SumJob` | `LatLng` as the window aggregate accumulator, declared with explicit `ProtoTypeInfo.proto(LatLng.class)`, checkpointed every 15 s; the source side of the 1.18 → 1.20 migration test below |
| `CentroidJob` | POJO accumulator (`IncrementalCentroidAccumulator`) whose `LatLng` field carries `@TypeInfo(ProtoFactory.class)`, checkpointed every 15 s |

`LatLngPojoTest` checks that `LatLng` is not a Flink POJO, so without this library it would fall
back to Kryo.

## Differences from the 1.18 and 1.19 tests

- **Every job registers through configuration**, including `SumJob` and `CentroidJob`, which use
  plain `getExecutionEnvironment()` on 1.18/1.19:

  ```java
  Configuration configuration = new Configuration();
  configuration.set(PipelineOptions.SERIALIZATION_CONFIG, List.of(
          "com.google.protobuf.AbstractMessage: {type: typeinfo, class: com.michalklempa.flink.protobuf.ProtoFactory}"));
  configuration.set(PipelineOptions.GENERIC_TYPES, false);

  StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(configuration);
  ```

  `ProtoFactory` is registered for `com.google.protobuf.AbstractMessage`, the superclass of all
  generated messages, so type extraction resolves every protobuf class to `ProtoTypeInfo`. Only
  stable public API is touched; the zero-code form is the same pair in the cluster `config.yaml`.
- **`PositionEvent.latLng` has no `@TypeInfo` annotation**, so this POJO field is resolved by the
  configuration route alone. The explicit (`SumJob`) and annotation (`CentroidJob`) routes are
  still exercised.
- **Generic types are disabled with `PipelineOptions.GENERIC_TYPES`** (`pipeline.generic-types:
  false`) instead of the `ExecutionConfig.disableGenericTypes()` deprecated in 1.20, and windows
  take `Duration` instead of the deprecated `Time`.

## How this proves serialization works

A Flink job can appear to work while never exercising a serializer at all: when consecutive
operators are **chained**, records are passed as Java object references within one task and no
serialization happens. A wrong serializer can also hide behind Flink's silent **Kryo fallback**.
The jobs close both loopholes:

1. **`env.disableOperatorChaining()`** forces every operator into its own task. Every record
   must cross a real task-to-task exchange, which means every record is written by
   `ProtoSerializer.serialize()` (`Message.toByteArray()`) and read back by
   `ProtoSerializer.deserialize()` (`Parser.parseFrom(byte[])`).

2. **`pipeline.generic-types: false`** makes Flink throw instead of falling back to Kryo for any
   type it cannot handle natively. Removing the `pipeline.serialization-config` entry from `Job`
   makes it fail at translation time with:

   ```
   UnsupportedOperationException: Generic types have been disabled in the ExecutionConfig
   and type com.google.type.LatLng is treated as a generic type.
   ```

   This negative control runs automatically in `mvn package`, see below.

`Job` prints the first event of each 15 s window. The generator index advances by about 15
between lines; gaps or repetitions would show directly:

```
Timestamp: 2026-12-10T10:30:30.090Z, {"latitude":48.1407,"longitude":17.1014}
Timestamp: 2026-12-10T10:30:45.127Z, {"latitude":48.1422,"longitude":17.104400000000002}
Timestamp: 2026-12-10T10:31:00.069Z, {"latitude":48.1437,"longitude":17.107400000000002}
```

`SumJob` prints the per-minute sum of coordinates and `CentroidJob` their per-minute mean, once
per minute.

## Automated route tests

`mvn package` runs positive and negative controls without executing a job. Each job exposes
`configuration()` and `build(env, latLngType)`, which `main` and the tests share; with generic
types disabled, a Kryo fallback fails while the graph is built and must name
`com.google.type.LatLng`.

| Test | Positive control | Negative control |
|---|---|---|
| `RegisteredRoutesTest` | each job translates with the jobs' `configuration()`, with `TypeInformation.of(LatLng.class)` and with `ProtoTypeInfo.proto(...)`; `LatLng` and `PositionEvent.latLng` resolve to `ProtoTypeInfo` | — |
| `UnregisteredRoutesTest` | `IncrementalCentroidAccumulator.sum` (`@TypeInfo`) resolves to `ProtoTypeInfo` | each job without the serialization-config entry falls back to Kryo, even with `ProtoTypeInfo.proto(...)` because `PositionEvent.latLng` is unannotated; `LatLng` and `PositionEvent.latLng` are `GenericTypeInfo`; the test-only `UnannotatedCentroidAccumulator` falls back to Kryo |

`pipeline.serialization-config` registers `ProtoFactory` in Flink's static, JVM-wide factory
registry (`TypeExtractor.registerFactory`), which cannot be undone, so surefire runs every test
class in its own JVM (`reuseForks=false`). The registration also succeeds only once per JVM: a
second environment created from the same configuration fails with
`A TypeInfoFactory for type 'class com.google.protobuf.AbstractMessage' is already registered`,
which `RegisteredRoutesTest` pins.

## Also verified on 1.20.4

- **The 1.18-built jar works unchanged** — this job also ran green against
  `flink-protobuf-serde:1.0.0-1.18-SNAPSHOT`, both with explicit `ProtoTypeInfo.proto(...)`
  wiring and with that jar's `Proto.register()` helper (dropped in the 1.20 build:
  it relied on `TypeExtractor.registerFactory`, which is `@Internal` API — the configuration
  route reaches the same registry through stable public surface only). Flink 1.20 keeps
  `createSerializer(ExecutionConfig)` abstract and its default
  `createSerializer(SerializerConfig)` delegates to it, so the 1.18-compiled override is still
  reached. The dedicated 1.20 build overrides the `SerializerConfig` variant directly, which
  Flink 2.x requires.

## Running

Toolchain is pinned via `.sdkmanrc` (Java 11, Maven 3.9) — `direnv`/`sdk env` picks it up.

Until `1.1.0-1.20` is published, install the library locally first:

```bash
cd ../flink-protobuf-serde-1.20 && mvn clean install
```

Then:

```bash
mvn clean package
mvn exec:exec@run
```

Run another job by overriding the main class, e.g.
`mvn exec:exec@run -Dmain.class=com.michalklempa.flink.protobuf.test.SumJob`.

`env.setParallelism(1)` keeps the generated sequence starting at index 0 and the rate at
exactly one event per second (with higher parallelism the `Long.MAX_VALUE` sequence is split
into per-subtask ranges with large offsets).

## State migration from Flink 1.18 (manual test)

Proves that a savepoint taken on Flink 1.18 with `1.1.0-1.18` restores on Flink 1.20 with
`1.1.0-1.20`. Both lines write the same snapshot class and format (version 1, message class name
only) and the same record bytes; on 1.20 the new snapshot resolves the old one through FLIP-263
`resolveSchemaCompatibility(oldSnapshot)`. `mvn exec:exec@run` runs a local MiniCluster that can
neither take nor restore savepoints, so this test uses standalone clusters.

### 0. Prerequisites

- `SumJob` (window aggregate whose `LatLng` accumulator is state serialized by `ProtoSerializer`)
  exists in both [`flink-protobuf-serde-1-18-test`](../flink-protobuf-serde-1-18-test) and here.
- Every operator in both copies needs the same explicit `.uid("...")`. State is matched by
  operator ID; auto-generated IDs depend on the job graph hashing and are not guaranteed stable
  across Flink versions.
- Build both jars with `SumJob` as the main class:

  ```bash
  cd ../flink-protobuf-serde-1-18-test && mvn clean package -Dmain.class=com.michalklempa.flink.protobuf.test.SumJob
  cd ../flink-protobuf-serde-1.20 && mvn install
  cd ../flink-protobuf-serde-1-20-test && mvn clean package -Dmain.class=com.michalklempa.flink.protobuf.test.SumJob
  ```

### 1. Run on Flink 1.18 and take a savepoint

```bash
SP=/tmp/flink-sp
tar xzf flink-1.18.1-bin-scala_2.12.tgz && cd flink-1.18.1
echo "state.savepoints.dir: file://$SP" >> conf/flink-conf.yaml
./bin/start-cluster.sh
./bin/flink run -d ../flink-protobuf-serde-1-18-test/target/flink-protobuf-serde-1-18-test-1.0.0-SNAPSHOT.jar
```

Wait for at least one checkpoint (15 s) and part of a window, note the last printed sums in
`log/*taskexecutor*.out`, then stop with a canonical savepoint (the cross-version format):

```bash
./bin/flink stop --savepointPath $SP --type canonical <jobId>
./bin/stop-cluster.sh
```

### 2. Restore on Flink 1.20

```bash
tar xzf flink-1.20.4-bin-scala_2.12.tgz && cd flink-1.20.4
./bin/start-cluster.sh
./bin/flink run -d -s $SP/savepoint-xxxx ../flink-protobuf-serde-1-20-test/target/flink-protobuf-serde-1-20-test-1.0.0-SNAPSHOT.jar
```

Do not pass `--allowNonRestoredState`: unmatched state must fail the restore.

### 3. Verify

- The job reaches RUNNING. A serializer mismatch fails at restore with `StateMigrationException`
  or an incompatible-serializer error.
- The first window after restore continues the sum from before the savepoint, and the generator
  continues from its saved index instead of restarting at `48.14 / 17.10`.
- Generic types stay disabled, so any Kryo fallback fails the job.
- After 15 s the first checkpoint is written by the 1.20 serializer; stop with a savepoint again
  and restore it on 1.20 to confirm the round trip.

### 4. Negative controls

- Accumulator declared as a different message class (e.g. `StringValue`): restore must fail as
  incompatible.
- The same with `ProtoTypeInfo.proto(NewClass.class, "com.google.type.LatLng")`: restore must
  succeed, proving `formerNames` reach the FLIP-263 compatibility check.

### Migrating a production job

1. While still on 1.18, give every operator a `uid`. If uids are added only now, take a fresh
   savepoint on 1.18 after deploying them.
2. Stop the job with a canonical savepoint.
3. Bump Flink to 1.20.x and `flink-protobuf-serde` to `1.1.0-1.20`; fix APIs deprecated in 1.20.
4. Optionally switch to global registration via `pipeline.serialization-config`; it produces the
   same serializer, so state stays compatible.
5. Start with `-s <savepoint>`, without `--allowNonRestoredState`.
