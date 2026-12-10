# flink-protobuf

Protobuf serialization for the Apache Flink DataStream API.

Flink ships no operator-to-operator serializer for protobuf messages. `flink-avro` integrates
Avro into Flink's type system (`AvroSerializer`, `AvroTypeInfo`, state schema evolution), but
protobuf has no equivalent — the official `flink-protobuf` module is a Table/SQL format (`RowData` ↔ bytes) and does not
touch the DataStream path. Without help, every protobuf
message in a DataStream job silently falls back to Kryo generic serialization.

This project fills the gap. Each Flink API line has its own library directory, so there are no
per-version branches; fixes to the shared classes go into every library directory:

| Directory | Purpose | Flink | Artifact version |
|---|---|---|---|
| [`flink-protobuf-serde-1.18/`](flink-protobuf-serde-1.18) | library, legacy line: `createSerializer(ExecutionConfig)` only | 1.18, 1.19 | `x.y.z-1.18` |
| [`flink-protobuf-serde-1.20/`](flink-protobuf-serde-1.20) | library on the 1.19+ APIs only: `createSerializer(SerializerConfig)` (FLIP-398), `resolveSchemaCompatibility(oldSnapshot)` (FLIP-263) | 1.20 | `x.y.z-1.20` |
| [`flink-protobuf-serde-1-18-test/`](flink-protobuf-serde-1-18-test) | test job on Flink 1.18 | 1.18 | uses `-1.18` |
| [`flink-protobuf-serde-1-19-test/`](flink-protobuf-serde-1-19-test) | test job on Flink 1.19, 1.18 build incl. config-route registration | 1.19 | uses `-1.18` |
| [`flink-protobuf-serde-1-20-test/`](flink-protobuf-serde-1-20-test) | test job on Flink 1.20, config-route registration | 1.20 | uses `-1.20` |

Both libraries provide `ProtoSerializer` (a `TypeSerializer` doing `Message.toByteArray()` /
`Parser.parseFrom(byte[])`), `ProtoSerializerSnapshot`, `ProtoTypeInfo` and `ProtoFactory`, generic
over any `com.google.protobuf.Message`, Java 11. Publishing is described in each library README.

## Using flink-protobuf-serde in your project

### pom.xml

Add to your `pom.xml`, matching your Flink version.

#### Flink 1.18 and 1.19

```xml
<dependency>
    <groupId>com.michalklempa</groupId>
    <artifactId>flink-protobuf-serde</artifactId>
    <version>1.1.0-1.18</version>
</dependency>
```

#### Flink 1.20

```xml
<dependency>
    <groupId>com.michalklempa</groupId>
    <artifactId>flink-protobuf-serde</artifactId>
    <version>1.1.0-1.20</version>
</dependency>
```

The library declares `flink-core` and `protobuf-java` as `provided` — your job supplies its own
Flink and protobuf versions.

### Wiring into the application

#### Flink 1.19+

**Global registration (Flink 1.19+)** — the FLIP-398 `pipeline.serialization-config` option.
One entry registering `ProtoFactory` for `com.google.protobuf.AbstractMessage` (the superclass
of every generated message) covers all protobuf types: plain
`TypeInformation.of(YourMessage.class)`, lambda return-type extraction and POJO fields all
resolve to `ProtoTypeInfo` automatically — no per-stream wiring.

In the cluster `config.yaml` (zero code; the option needs the standard YAML parser, i.e.
`config.yaml`, not the legacy `flink-conf.yaml`):

```yaml
pipeline.serialization-config:
  - com.google.protobuf.AbstractMessage: { type: typeinfo, class: com.michalklempa.flink.protobuf.ProtoFactory }
```

Or programmatically, through the same public option:

```java
Configuration configuration = new Configuration();
configuration.

set(PipelineOptions.SERIALIZATION_CONFIG, List.of(
        "com.google.protobuf.AbstractMessage: {type: typeinfo, class: com.michalklempa.flink.protobuf.ProtoFactory}"));

StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(configuration);
```

There is deliberately no `register()`-style code route in this library: the only programmatic
seam, `TypeExtractor.registerFactory`, is `@Internal` API. The configuration route reaches the
same registry through stable public surface — it is exactly what FLIP-398 designed for this
purpose.

The registration is JVM-wide and, in Flink 1.19 and 1.20, succeeds only once per JVM: creating a
second `StreamExecutionEnvironment` from a configuration carrying this entry fails with
`A TypeInfoFactory for type 'class com.google.protobuf.AbstractMessage' is already registered`.
Create the environment once per JVM, which matters in test suites.

In Flink 1.19+, the older Flink 1.18 way also works.

#### Flink 1.18+

On Flink 1.18, protobuf fields require explicit type information — there is no autodiscovery.
There are two ways to specify it:

##### 1. Explicit `ProtoTypeInfo.proto()` for direct protobuf streams

When a stream contains protobuf messages directly, attach `ProtoTypeInfo.proto(...)` to source
constructors and `.returns(...)` after lambdas:

```java
GeneratorFunction<Long, LatLng> generator = index -> LatLng.newBuilder()
        .setLatitude(48.14 + index * 0.0001)
        .setLongitude(17.10 + index * 0.0002)
        .build();

DataGeneratorSource<LatLng> source = new DataGeneratorSource<>(
        generator,
        Long.MAX_VALUE,
        RateLimiterStrategy.perSecond(1),
        ProtoTypeInfo.proto(LatLng.class));

DataStream<LatLng> positions =
        env.fromSource(source, WatermarkStrategy.noWatermarks(), "position");
```

After lambdas whose return type Flink cannot infer:

```java
DataStream<LatLng> positions = input
        .map(value -> toLatLng(value))
        .returns(ProtoTypeInfo.proto(LatLng.class));
```

##### 2. Annotation-based discovery for POJO fields with protobuf

When a protobuf message is a field in a regular Java POJO, annotate it with `@TypeInfo(ProtoFactory.class)`.
Flink discovers this annotation via reflection and applies the protobuf serializer to that field:

```java
public class PositionEvent {
    public long timestamp;

    @TypeInfo(ProtoFactory.class)
    public LatLng latLng;

    public PositionEvent() {
    }

    public PositionEvent(long timestamp, LatLng latLng) {
        this.timestamp = timestamp;
        this.latLng = latLng;
    }
}
```

When your stream produces `PositionEvent` objects (via a map, filter, or other transformation),
Flink automatically discovers the `@TypeInfo` annotation on the `latLng` field and applies
`ProtoFactory` to create the correct serializer:

```java
DataStream<LatLng> latLngs = /* source of LatLng protobuf messages */;

DataStream<PositionEvent> events = latLngs.map(latLng ->
        new PositionEvent(System.currentTimeMillis(), latLng)
);
```

The annotation eliminates the need for `.returns(ProtoTypeInfo.proto(...))` when the field type
is already known through the POJO class structure.

### Verifying the serde is actually used

Flink falls back to Kryo silently — a job can run fine while never touching this library. To
verify the wiring, disable generic types:

```java
StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
env.

getConfig().

disableGenericTypes();
```

The config form is `pipeline.generic-types: false`. With this set, any stream that would use
Kryo fails fast at job translation:

```
UnsupportedOperationException: Generic types have been disabled in the ExecutionConfig
and type com.google.type.LatLng is treated as a generic type.
```

If the job starts, every protobuf record on the wire goes through `ProtoSerializer`. Keeping
the flag on permanently is a good guard against accidental Kryo regressions.

## Protobuf in Flink state

Protobuf types work in keyed and operator state (`ValueState`, `MapState`, windows, joins) with
checkpointing enabled. The serializer snapshot written into every checkpoint and savepoint holds
only the fully qualified name of the message class. On restore the new serializer is
`compatibleAsIs` when its message class has the same name; any other class, or a non-protobuf
serializer, is `incompatible` and the restore fails.

No schema check happens on restore: protobuf bytes are self-describing, so Flink parses the old
bytes with whatever class the state descriptor names. Field additions and removals follow the
usual protobuf rules; field number reuse, type changes and `required` changes produce wrong data
or `InvalidProtocolBufferException` at runtime. Schema discipline is yours.

### Restoring into a renamed or moved message class

When the message class was renamed or repackaged, or the old class is no longer on the
classpath, declare the former names explicitly:

```java
ValueStateDescriptor<NewEvent> descriptor = new ValueStateDescriptor<>(
        "event", ProtoTypeInfo.proto(NewEvent.class, "com.example.legacy.OldEvent"));
```

A former name is accepted as `compatibleAsIs` only when it is listed. Former names do not take
part in `equals`/`hashCode` of the type information or the serializer, and the next checkpoint is
written with the new class name, so the declaration can be removed after one successful
checkpoint or savepoint. The `@TypeInfo(ProtoFactory.class)` annotation and the
`pipeline.serialization-config` route have no way to pass former names; use
`ProtoTypeInfo.proto(...)` in the state descriptor for a migration.

## Status

Operator-to-operator serialization and state serialization are implemented on Flink 1.18, 1.19
and 1.20. A Flink 2.x line is planned.
Schema evolution is left to protobuf wire-format rules; the snapshot carries no descriptor.

## Related work

Existing approaches to protobuf-in-Flink differ in *where* the serializer hooks into the stack,
and that placement decides everything downstream: performance envelope, state compatibility,
and whether Flink's Kryo kill-switch can be used at all.

| Library                                                                               | Hook level              | `disableGenericTypes()` usable | Notes                                                                                 |
|---------------------------------------------------------------------------------------|-------------------------|--------------------------------|---------------------------------------------------------------------------------------|
| [twitter/chill](https://github.com/twitter/chill) (`chill-protobuf`)                  | Kryo default serializer | ❌                             | `registerTypeWithKryoSerializer(...)`; Kryo 2.x, matches Flink 1.x                    |
| [magro/kryo-serializers](https://github.com/magro/kryo-serializers) (`de.javakaffee`) | Kryo default serializer | ❌                             | same approach; recent releases target Kryo 5, incompatible with Flink 1.x's Kryo 2.24 |
| [findify/flink-protobuf](https://github.com/findify/flink-protobuf)                   | `TypeInformation`       | ✅                             | Scala/ScalaPB-first, Flink 1.13 era, dormant since 2021                               |
| Apache `flink-protobuf` (official)                                                    | Table/SQL format        | n/a                            | `RowData` ↔ bytes for SQL connectors; does not touch the DataStream path              |
| Apache `flink-avro`                                                                   | `TypeInformation`       | ✅                             | the archetype — Avro only, includes state schema evolution                            |
| **this project**                                                                      | `TypeInformation`       | ✅                             | plain Java, any `Message`, Flink 1.18 & 1.20                                          |

**Kryo-hook family** (chill-protobuf, de.javakaffee's `ProtobufSerializer`): both wrap
`toByteArray()`/`parseFrom()` in a `com.esotericsoftware.kryo.Serializer` registered via
`env.getConfig().registerTypeWithKryoSerializer(...)`. The payload bytes are protobuf, but the
message type remains a *generic type* to Flink — records still travel through `KryoSerializer`
as the outer envelope. The consequence is architectural, not cosmetic: calling
`env.getConfig().disableGenericTypes()` makes such jobs fail, because the setting forbids
exactly the code path these libraries live on. You must keep Kryo fallback enabled globally,
which means a forgotten registration for some *other* type degrades silently instead of failing
fast. There is also a version-coupling cost: the Kryo serializer API must match Flink's bundled
Kryo (2.24 for Flink 1.x), which rules out current `de.javakaffee` releases (Kryo 5).
Performance-wise it should not matter if coupling is done via Kryo or directly on `TypeInformation`,
same Protobuf `toBytes()` is used in both cases.

**TypeInformation family** (flink-avro, findify, this project): the serializer plugs into
Flink's own type system as a first-class `TypeSerializer`, so protobuf types stop being generic
types altogether. `disableGenericTypes()` becomes *usable as a guard* — the design goal here:
the strictest serialization setting stays on, protobuf flows through a purpose-built serializer,
and anything that would silently fall back to Kryo fails at translation time instead. Compared
to findify's library, this project is plain-Java-first (no ScalaPB/Scala dependency, no default
instance parameter at every call site).

## License

[Apache-2.0](LICENSE)

## Notes for Claude

- No parent pom: each directory is an independent Maven project (Java 11, Maven 3.9.10 via `.sdkmanrc`/`.envrc`).
  Version suffix of the library is the target Flink, e.g. `1.1.0-1.20`. One library directory per Flink API line
  (`flink-protobuf-serde-1.18/`, `flink-protobuf-serde-1.20/`), no per-version branches; `.claude/PLAN.md` has design
  decisions and open tasks.
- The `*-test` modules depend on a released serde artifact, not the sibling source. Run `mvn install` in
  the matching `flink-protobuf-serde-1.*/` first when testing an unreleased version.
- Library tests (in `flink-protobuf-serde-1.*/`): `mvn clean test`, `mvn test -Dtest=ProtoSerializerTest#methodName`.
  Release: `mvn clean deploy -Prelease`. Test modules: `mvn package` runs the automated route tests; running a job
  (`mvn exec:exec@run`) succeeds when it prints ProtoJSON.
- `ProtoSerializerSnapshot` writes only the message class name (version 1). Any change to the written layout needs a new
  version and a `readSnapshot` branch for every version ever shipped. Compatibility compares class names as strings,
  never `Class` identity, so a missing old class still restores when declared as a former name.
- Flink-version differences: 1.18 implements `createSerializer(ExecutionConfig)` and
  `resolveSchemaCompatibility(TypeSerializer newSerializer)` (called on the old snapshot). 1.20 implements
  `createSerializer(SerializerConfig)` and FLIP-263 `resolveSchemaCompatibility(TypeSerializerSnapshot oldSnapshot)`
  (called on the new snapshot); the still-abstract `createSerializer(ExecutionConfig)` is `@Deprecated` and only
  delegates, the legacy compatibility direction is left to Flink's default bridge. In 1.20 the new snapshot carries
  `formerNames` in memory (transient, never written), so the snapshot format stays version 1 in both lines.
  `ProtoSerializer` serialization, `ProtoFactory` and the snapshot read/write are identical: apply such changes to both.
- Global registration works only on 1.19+ via `pipeline.serialization-config` (FLIP-398) mapping
  `com.google.protobuf.AbstractMessage` to `ProtoFactory`. Do not add a `register()` calling
  `TypeExtractor.registerFactory` (`@Internal`, removed on purpose). On 1.18 use `ProtoTypeInfo.proto(...)` /
  `.returns(...)`.
- Unit tests use well-known types (e.g. `Timestamp`), so `protoc` is not needed. Test jobs must keep
  `disableOperatorChaining()` and generic types disabled (`disableGenericTypes()` on 1.18/1.19,
  `PipelineOptions.GENERIC_TYPES` false on 1.20). The 1-18, 1-19 and 1-20 test modules carry the same jobs
  (`Job`, `SumJob`, `CentroidJob`) and `LatLngPojoTest`: apply job changes to all three. Intended differences:
  1-19/1-20 `Job` registers via serialization-config; 1-20 uses it in every job, leaves `PositionEvent.latLng`
  unannotated and avoids 1.20-deprecated API (`Time`, `disableGenericTypes()`).
- Each job keeps `main` thin: `configuration()` (1.19 `Job`, all 1.20 jobs) and `build(env, latLngType)` are shared
  with the route tests. Tests that create an environment from `configuration()` belong in `RegisteredRoutesTest`
  only, every other test in `UnregisteredRoutesTest`: the registration is JVM-wide and allowed once per JVM, so it
  would turn the negatives green. Keep surefire `reuseForks=false`, and keep every negative differing from its
  positive in exactly one route and asserting the `LatLng` Kryo-fallback message.
