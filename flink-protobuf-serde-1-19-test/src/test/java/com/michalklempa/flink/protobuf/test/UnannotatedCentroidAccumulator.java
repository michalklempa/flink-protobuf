package com.michalklempa.flink.protobuf.test;

import com.google.type.LatLng;

/**
 * {@link IncrementalCentroidAccumulator} without {@code @TypeInfo(ProtoFactory.class)} on its {@code LatLng} field:
 * the negative control for the annotation route.
 */
public class UnannotatedCentroidAccumulator {

    public long n;

    public LatLng sum;

    public long timestamp;

    public UnannotatedCentroidAccumulator() {
    }
}
