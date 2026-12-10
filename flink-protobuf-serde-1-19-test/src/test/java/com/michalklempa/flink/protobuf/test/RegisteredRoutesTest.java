package com.michalklempa.flink.protobuf.test;

import com.google.type.LatLng;
import com.michalklempa.flink.protobuf.ProtoTypeInfo;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.types.PojoTestUtils;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Positive controls for the {@code pipeline.serialization-config} route, whose negative controls are in
 * {@link UnregisteredRoutesTest}. Creating an environment from {@link Job#configuration()} registers
 * {@code ProtoFactory} in Flink's static, JVM-wide factory registry; surefire runs each test class in a fresh JVM, so
 * the registration cannot leak into {@link UnregisteredRoutesTest}.
 *
 * <p>The registration can happen only once per JVM: a second environment created from the same configuration fails
 * with "A TypeInfoFactory for type 'class com.google.protobuf.AbstractMessage' is already registered", so all tests
 * share one environment.
 */
class RegisteredRoutesTest {

    private static StreamExecutionEnvironment env;

    @BeforeAll
    static void registerThroughSerializationConfig() {
        env = StreamExecutionEnvironment.getExecutionEnvironment(Job.configuration());
    }

    @Test
    void jobTranslatesWithSerializationConfigOnly() {
        assertDoesNotThrow(() -> {
            Job.build(env, TypeInformation.of(LatLng.class));
            env.getStreamGraph();
        });
    }

    @Test
    void serializationConfigResolvesLatLngEverywhere() {
        assertInstanceOf(ProtoTypeInfo.class, TypeInformation.of(LatLng.class));
        assertInstanceOf(ProtoTypeInfo.class, UnregisteredRoutesTest.fieldType(UnannotatedPositionEvent.class, "latLng"));
        PojoTestUtils.assertSerializedAsPojoWithoutKryo(UnannotatedPositionEvent.class);
    }

    /** Pins Flink behavior: a second environment from the same configuration in one JVM fails to register. */
    @Test
    void secondRegistrationInSameJvmFails() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> StreamExecutionEnvironment.getExecutionEnvironment(Job.configuration()));
        assertTrue(String.valueOf(e.getCause()).contains("is already registered"), String.valueOf(e.getCause()));
    }
}
