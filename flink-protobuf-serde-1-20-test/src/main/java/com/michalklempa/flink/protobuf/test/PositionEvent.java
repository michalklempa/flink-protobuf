package com.michalklempa.flink.protobuf.test;

import com.google.type.LatLng;

import java.time.Instant;

public class PositionEvent {

    public long timestamp;

    // No @TypeInfo(ProtoFactory.class) on purpose, unlike the 1.18/1.19 tests: on 1.20 this field must be
    // resolved by the pipeline.serialization-config registration alone.
    public LatLng latLng;

    public PositionEvent() {
    }

    public PositionEvent(long timestamp, LatLng latLng) {
        this.timestamp = timestamp;
        this.latLng = latLng;
    }

    @Override
    public String toString() {
        return "PositionEvent{" +
                "timestamp=" + Instant.ofEpochMilli(timestamp) +
                ", position=" + latLng +
                '}';
    }
}
