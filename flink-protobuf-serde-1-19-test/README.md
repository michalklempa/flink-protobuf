# flink-protobuf-serde-1-19-test

The same jobs as [`flink-protobuf-serde-1-18-test`](../flink-protobuf-serde-1-18-test), run on
Flink 1.19 against the 1.18 build of [`flink-protobuf-serde`](../flink-protobuf-serde-1.18)
(`1.1.0-1.18`). It proves the 1.18 jar works unchanged on 1.19, including state serialization
via `ProtoSerializerSnapshot` on checkpoints.

## Differences from the 1.18 test

Only `Job.java` differs: instead of `ProtoTypeInfo.proto(LatLng.class)`, the source uses plain
`TypeInformation.of(LatLng.class)` and registration happens through the FLIP-398
`pipeline.serialization-config` route, which does not exist on 1.18:

```java
Configuration configuration = new Configuration();
configuration.set(PipelineOptions.SERIALIZATION_CONFIG, List.of(
        "com.google.protobuf.AbstractMessage: {type: typeinfo, class: com.michalklempa.flink.protobuf.ProtoFactory}"));

StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(configuration);
```

`SumJob`, `CentroidJob`, `PositionEvent`, `IncrementalCentroidAccumulator` and `LatLngPojoTest`
are identical to the 1.18 test. See its README for the pipeline description, the verification
approach (`disableOperatorChaining()`, `disableGenericTypes()`) and the expected output.

## Automated route tests

`mvn package` runs the same `UnregisteredRoutesTest` as the 1.18 test (explicit and annotation
routes, positive and negative), plus the negative control for the configuration route: without
registration, `LatLng` resolves to `GenericTypeInfo`. The positive controls for the configuration
route are in `RegisteredRoutesTest`: `Job` translates with `TypeInformation.of(LatLng.class)` and
`Job.configuration()` only, and the unannotated `UnannotatedPositionEvent.latLng` resolves to
`ProtoTypeInfo`.

`pipeline.serialization-config` registers `ProtoFactory` in Flink's static, JVM-wide factory
registry (`TypeExtractor.registerFactory`), which cannot be undone. Surefire therefore runs every
test class in its own JVM (`reuseForks=false`); with a shared JVM the registration leaks into
`UnregisteredRoutesTest` and its negatives fail. The registration also succeeds only once per JVM:
a second environment created from the same configuration fails with
`A TypeInfoFactory for type 'class com.google.protobuf.AbstractMessage' is already registered`,
which `RegisteredRoutesTest` pins.

## Running

Toolchain is pinned via `.sdkmanrc` (Java 11, Maven 3.9) — `direnv`/`sdk env` picks it up.

```bash
mvn clean package
mvn exec:exec@run
```

Run another job by overriding the main class, e.g.
`mvn exec:exec@run -Dmain.class=com.michalklempa.flink.protobuf.test.SumJob`.
