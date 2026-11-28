# flink-protobuf-serde-1-20-test

Self-contained Flink 1.20 streaming job proving that
[`flink-protobuf-serde`](../flink-protobuf-serde-1.20) serializes protobuf messages on the
operator-to-operator wire, and that the FLIP-398 `pipeline.serialization-config` route
registers the serializer globally on 1.20 — there is no `ProtoTypeInfo.proto(...)` call
anywhere in the job.

## The pipeline

```
DataGeneratorSource<LatLng>  --(network exchange)-->  map(LatLng -> ProtoJSON)  -->  print
```

- The source generates one `google.type.LatLng` per second (`RateLimiterStrategy.perSecond(1)`),
  a publicly published protobuf class from `proto-google-common-protos` — no dependency on any
  other project in this repository.
- The source is constructed with plain `TypeInformation.of(LatLng.class)`. Registration happens
  purely through configuration (`PipelineOptions.SERIALIZATION_CONFIG`, the FLIP-398 route that
  is impossible on 1.18):

  ```java
  Configuration configuration = new Configuration();
  configuration.set(PipelineOptions.SERIALIZATION_CONFIG, List.of(
          "com.google.protobuf.AbstractMessage: {type: typeinfo, class: com.michalklempa.flink.protobuf.ProtoFactory}"));

  StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(configuration);
  ```

  `ProtoFactory` is registered for `com.google.protobuf.AbstractMessage`, the superclass of all
  generated messages, so type extraction resolves every protobuf class to `ProtoTypeInfo` and
  plugs `ProtoSerializer` into Flink's type system. Only stable public API is touched — the
  equivalent zero-code form is the same pair in the cluster `config.yaml`.
- The map operator converts each message to JSON via `JsonFormat` and prints it.

## How this proves serialization works

A Flink job can appear to work while never exercising a serializer at all: when consecutive
operators are **chained**, records are passed as Java object references within one task and no
serialization happens. A wrong serializer can also hide behind Flink's silent **Kryo fallback**.
This job closes both loopholes:

1. **`env.disableOperatorChaining()`** — forces source and map into separate tasks. Every record
   must cross a real task-to-task exchange, which means every record is written by
   `ProtoSerializer.serialize()` (`Message.toByteArray()`) and read back by
   `ProtoSerializer.deserialize()` (`Parser.parseFrom(byte[])`).

2. **`env.getConfig().disableGenericTypes()`** — makes Flink throw instead of falling back to
   Kryo for any type it cannot handle natively. Removing the `pipeline.serialization-config`
   entry makes the job fail at translation time with:

   ```
   UnsupportedOperationException: Generic types have been disabled in the ExecutionConfig
   and type com.google.type.LatLng is treated as a generic type.
   ```

   This is the negative control for this test — verified on Flink 1.20.4.

Successful output therefore means: records were generated as protobuf objects, serialized to
protobuf bytes, shipped across a task boundary, deserialized back, and converted to JSON —
with Kryo provably out of the picture:

```
{"latitude":48.14,"longitude":17.1}
{"latitude":48.140100000000004,"longitude":17.1002}
{"latitude":48.1402,"longitude":17.1004}
```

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
  exists in [`flink-protobuf-serde-1-18-test`](../flink-protobuf-serde-1-18-test) and must be
  present here as well; on 1.20 replace `Time.minutes(1L)` with `Duration.ofMinutes(1)`.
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
- `disableGenericTypes()` stays on, so any Kryo fallback fails the job.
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
