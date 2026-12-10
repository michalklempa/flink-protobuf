package com.michalklempa.flink.protobuf.test;

import com.google.type.LatLng;
import com.michalklempa.flink.protobuf.ProtoTypeInfo;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.types.PojoTestUtils;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Positive controls for the {@code pipeline.serialization-config} route, whose negative controls are in
 * {@link UnregisteredRoutesTest}. Creating an environment from the jobs' configuration registers {@code ProtoFactory}
 * in Flink's static, JVM-wide factory registry; surefire runs each test class in a fresh JVM, so the registration
 * cannot leak into {@link UnregisteredRoutesTest}.
 *
 * <p>The registration can happen only once per JVM, so all tests share one environment.
 */
class RegisteredRoutesTest {

    private static StreamExecutionEnvironment env;

    @BeforeAll
    static void registerThroughSerializationConfig() {
        env = StreamExecutionEnvironment.getExecutionEnvironment(Job.configuration());
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("com.michalklempa.flink.protobuf.test.UnregisteredRoutesTest#jobs")
    void translatesWithSerializationConfigOnly(String name, UnregisteredRoutesTest.Pipeline job) {
        assertDoesNotThrow(() -> {
            job.build(env, TypeInformation.of(LatLng.class));
            env.getStreamGraph();
        });
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("com.michalklempa.flink.protobuf.test.UnregisteredRoutesTest#jobs")
    void translatesWithSerializationConfigAndExplicitProtoTypeInfo(String name, UnregisteredRoutesTest.Pipeline job) {
        assertDoesNotThrow(() -> {
            job.build(env, ProtoTypeInfo.proto(LatLng.class));
            env.getStreamGraph();
        });
    }

    @Test
    void serializationConfigResolvesLatLngEverywhere() {
        assertInstanceOf(ProtoTypeInfo.class, TypeInformation.of(LatLng.class));
        assertInstanceOf(ProtoTypeInfo.class, UnregisteredRoutesTest.fieldType(PositionEvent.class, "latLng"));
        PojoTestUtils.assertSerializedAsPojoWithoutKryo(PositionEvent.class);
    }

    /** Pins Flink behavior: a second environment from the same configuration in one JVM fails to register. */
    @Test
    void secondRegistrationInSameJvmFails() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> StreamExecutionEnvironment.getExecutionEnvironment(Job.configuration()));
        assertTrue(String.valueOf(e.getCause()).contains("is already registered"), String.valueOf(e.getCause()));
    }
}
