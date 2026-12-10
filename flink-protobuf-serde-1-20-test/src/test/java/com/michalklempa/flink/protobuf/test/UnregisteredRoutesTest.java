package com.michalklempa.flink.protobuf.test;

import com.google.type.LatLng;
import com.michalklempa.flink.protobuf.ProtoTypeInfo;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.typeutils.GenericTypeInfo;
import org.apache.flink.api.java.typeutils.PojoTypeInfo;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.types.PojoTestUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.params.provider.Arguments.arguments;

/**
 * Negative controls for the {@code pipeline.serialization-config} route, whose positive controls are in
 * {@link RegisteredRoutesTest} (another JVM), and positive and negative controls for the
 * {@code @TypeInfo(ProtoFactory.class)} route. Jobs are translated into a stream graph, never executed: with generic
 * types disabled, a Kryo fallback fails translation. The environment here differs from the jobs' only by the missing
 * serialization-config entry.
 */
class UnregisteredRoutesTest {

    private static final String LATLNG_KRYO_FALLBACK = "com.google.type.LatLng is treated as a generic type";

    interface Pipeline {
        void build(StreamExecutionEnvironment env, TypeInformation<LatLng> latLngType);
    }

    static Stream<Arguments> jobs() {
        return Stream.of(
                arguments("Job", (Pipeline) Job::build),
                arguments("SumJob", (Pipeline) SumJob::build),
                arguments("CentroidJob", (Pipeline) CentroidJob::build));
    }

    static StreamExecutionEnvironment unregisteredEnvironment() {
        Configuration configuration = new Configuration();
        configuration.set(PipelineOptions.GENERIC_TYPES, false);
        return StreamExecutionEnvironment.getExecutionEnvironment(configuration);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("jobs")
    void fallsBackToKryoWithoutSerializationConfig(String name, Pipeline job) {
        assertKryoFallback(job, TypeInformation.of(LatLng.class));
    }

    /** {@code PositionEvent.latLng} is unannotated on 1.20, so declaring {@code LatLng} explicitly is not enough. */
    @ParameterizedTest(name = "{0}")
    @MethodSource("jobs")
    void explicitProtoTypeInfoAloneFallsBackToKryo(String name, Pipeline job) {
        assertKryoFallback(job, ProtoTypeInfo.proto(LatLng.class));
    }

    @Test
    void latLngIsGenericWithoutSerializationConfig() {
        assertInstanceOf(GenericTypeInfo.class, TypeInformation.of(LatLng.class));
        assertInstanceOf(GenericTypeInfo.class, fieldType(PositionEvent.class, "latLng"));
        assertThrows(AssertionError.class, () -> PojoTestUtils.assertSerializedAsPojoWithoutKryo(PositionEvent.class));
    }

    @Test
    void annotatedPojoFieldUsesProtoTypeInfo() {
        assertInstanceOf(ProtoTypeInfo.class, fieldType(IncrementalCentroidAccumulator.class, "sum"));
        PojoTestUtils.assertSerializedAsPojoWithoutKryo(IncrementalCentroidAccumulator.class);
    }

    @Test
    void unannotatedPojoFieldFallsBackToKryo() {
        assertInstanceOf(GenericTypeInfo.class, fieldType(UnannotatedCentroidAccumulator.class, "sum"));
        assertThrows(AssertionError.class,
                () -> PojoTestUtils.assertSerializedAsPojoWithoutKryo(UnannotatedCentroidAccumulator.class));
    }

    private static void assertKryoFallback(Pipeline job, TypeInformation<LatLng> latLngType) {
        StreamExecutionEnvironment env = unregisteredEnvironment();
        UnsupportedOperationException e = assertThrows(UnsupportedOperationException.class, () -> {
            job.build(env, latLngType);
            env.getStreamGraph();
        });
        assertTrue(e.getMessage().contains(LATLNG_KRYO_FALLBACK), e.getMessage());
    }

    static TypeInformation<?> fieldType(Class<?> pojo, String field) {
        PojoTypeInfo<?> info = assertInstanceOf(PojoTypeInfo.class, TypeInformation.of(pojo));
        return info.getTypeAt(field);
    }
}
