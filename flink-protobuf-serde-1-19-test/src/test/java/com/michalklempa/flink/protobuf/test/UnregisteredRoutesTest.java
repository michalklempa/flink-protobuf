package com.michalklempa.flink.protobuf.test;

import com.google.type.LatLng;
import com.michalklempa.flink.protobuf.ProtoTypeInfo;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.typeutils.GenericTypeInfo;
import org.apache.flink.api.java.typeutils.PojoTypeInfo;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.types.PojoTestUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.params.provider.Arguments.arguments;

/**
 * Positive and negative controls for the explicit {@code ProtoTypeInfo.proto(...)} and the
 * {@code @TypeInfo(ProtoFactory.class)} routes, and the negative control for the {@code pipeline.serialization-config}
 * route; its positive controls are in {@link RegisteredRoutesTest}, which must run in another JVM. Each job is translated into a stream graph, never executed: with generic
 * types disabled, a Kryo fallback fails translation. Every negative differs from its positive in exactly one route.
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

    @ParameterizedTest(name = "{0}")
    @MethodSource("jobs")
    void translatesWithExplicitProtoTypeInfo(String name, Pipeline job) {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        assertDoesNotThrow(() -> {
            job.build(env, ProtoTypeInfo.proto(LatLng.class));
            env.getStreamGraph();
        });
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("jobs")
    void fallsBackToKryoWithoutProtoTypeInfo(String name, Pipeline job) {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        UnsupportedOperationException e = assertThrows(UnsupportedOperationException.class, () -> {
            job.build(env, TypeInformation.of(LatLng.class));
            env.getStreamGraph();
        });
        assertTrue(e.getMessage().contains(LATLNG_KRYO_FALLBACK), e.getMessage());
    }

    @Test
    void annotatedPojoFieldsUseProtoTypeInfo() {
        assertInstanceOf(ProtoTypeInfo.class, fieldType(PositionEvent.class, "latLng"));
        assertInstanceOf(ProtoTypeInfo.class, fieldType(IncrementalCentroidAccumulator.class, "sum"));
        PojoTestUtils.assertSerializedAsPojoWithoutKryo(PositionEvent.class);
        PojoTestUtils.assertSerializedAsPojoWithoutKryo(IncrementalCentroidAccumulator.class);
    }

    @Test
    void unannotatedPojoFieldsFallBackToKryo() {
        assertInstanceOf(GenericTypeInfo.class, fieldType(UnannotatedPositionEvent.class, "latLng"));
        assertInstanceOf(GenericTypeInfo.class, fieldType(UnannotatedCentroidAccumulator.class, "sum"));
        assertThrows(AssertionError.class,
                () -> PojoTestUtils.assertSerializedAsPojoWithoutKryo(UnannotatedPositionEvent.class));
        assertThrows(AssertionError.class,
                () -> PojoTestUtils.assertSerializedAsPojoWithoutKryo(UnannotatedCentroidAccumulator.class));
    }

    @Test
    void latLngIsGenericWithoutSerializationConfig() {
        assertInstanceOf(GenericTypeInfo.class, TypeInformation.of(LatLng.class));
    }

    static TypeInformation<?> fieldType(Class<?> pojo, String field) {
        PojoTypeInfo<?> info = assertInstanceOf(PojoTypeInfo.class, TypeInformation.of(pojo));
        return info.getTypeAt(field);
    }
}
