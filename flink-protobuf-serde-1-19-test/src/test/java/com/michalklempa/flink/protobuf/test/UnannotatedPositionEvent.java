package com.michalklempa.flink.protobuf.test;

import com.google.type.LatLng;

/**
 * {@link PositionEvent} without {@code @TypeInfo(ProtoFactory.class)} on its {@code LatLng} field: the negative control
 * for the annotation route.
 */
public class UnannotatedPositionEvent {

    public long timestamp;

    public LatLng latLng;

    public UnannotatedPositionEvent() {
    }
}
