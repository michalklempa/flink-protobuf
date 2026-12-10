package com.michalklempa.flink.protobuf.test;

import com.google.protobuf.util.JsonFormat;
import com.google.type.LatLng;
import com.michalklempa.flink.protobuf.ProtoTypeInfo;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.connector.datagen.source.GeneratorFunction;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;

import java.time.Duration;
import java.util.List;

public class SumJob {

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(configuration());
        build(env, ProtoTypeInfo.proto(LatLng.class));
        env.execute("flink-protobuf-serde-1-20-test");
    }

    /** Registers {@code ProtoFactory} through {@code pipeline.serialization-config} (FLIP-398) and disables generic types. */
    static Configuration configuration() {
        Configuration configuration = new Configuration();
        configuration.set(PipelineOptions.SERIALIZATION_CONFIG, List.of(
                "com.google.protobuf.AbstractMessage: {type: typeinfo, class: com.michalklempa.flink.protobuf.ProtoFactory}"));
        configuration.set(PipelineOptions.GENERIC_TYPES, false);
        return configuration;
    }

    /**
     * Builds the pipeline on {@code env}. {@code latLngType} declares {@code LatLng} wherever the pipeline needs
     * explicit type information, so tests can build the same graph with a registration route removed.
     */
    static void build(StreamExecutionEnvironment env, TypeInformation<LatLng> latLngType) {
        env.setParallelism(1);
        env.disableOperatorChaining();
        env.enableCheckpointing(15000L);

        GeneratorFunction<Long, LatLng> generator = index -> LatLng.newBuilder()
                .setLatitude(48.14 + index * 0.0001)
                .setLongitude(17.10 + index * 0.0002)
                .build();

        DataGeneratorSource<LatLng> source = new DataGeneratorSource<>(
                generator,
                Long.MAX_VALUE,
                RateLimiterStrategy.perSecond(1),
                latLngType);

        env.fromSource(source, WatermarkStrategy.noWatermarks(), "position")
                .map(latLng -> JsonFormat.printer().omittingInsignificantWhitespace().print(latLng))
                .map(json -> {
                    LatLng.Builder builder = LatLng.newBuilder();
                    JsonFormat.parser().merge(json, builder);
                    return new PositionEvent(System.currentTimeMillis(), builder.build());
                })
                .assignTimestampsAndWatermarks(WatermarkStrategy.<PositionEvent>forMonotonousTimestamps().withTimestampAssigner((element, recordTimestamp) -> element.timestamp))
                .windowAll(TumblingEventTimeWindows.of(Duration.ofMinutes(1L)))
                .aggregate(new AggregateFunction<PositionEvent, LatLng, PositionEvent>() {
                               @Override
                               public LatLng createAccumulator() {
                                   return LatLng.newBuilder().build();
                               }

                               @Override
                               public LatLng add(PositionEvent value, LatLng accumulator) {
                                   return accumulator.toBuilder().setLatitude(accumulator.getLatitude() + value.latLng.getLatitude()).setLongitude(accumulator.getLongitude() + value.latLng.getLongitude()).build();
                               }

                               @Override
                               public PositionEvent getResult(LatLng accumulator) {
                                   return new PositionEvent(System.currentTimeMillis(), accumulator);
                               }

                               @Override
                               public LatLng merge(LatLng a, LatLng b) {
                                   return a.toBuilder().setLatitude(a.getLatitude() + b.getLatitude()).setLongitude(a.getLongitude() + b.getLongitude()).build();
                               }
                           }, latLngType,
                        TypeInformation.of(PositionEvent.class))
                .map(event -> "Timestamp: " + event.timestamp + ", " +
                        JsonFormat.printer().omittingInsignificantWhitespace().print(event.latLng))
                .print();
    }
}
