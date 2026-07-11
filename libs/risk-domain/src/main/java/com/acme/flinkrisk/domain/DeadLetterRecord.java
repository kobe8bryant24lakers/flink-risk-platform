package com.acme.flinkrisk.domain;

import java.io.Serializable;
import java.time.Instant;

public record DeadLetterRecord(
    String sourceTopic,
    int sourcePartition,
    long sourceOffset,
    Instant sourceTimestamp,
    String sourceKey,
    String rawValue,
    int rawValueLength,
    boolean rawValueTruncated,
    String failureCode,
    String failureReason) implements Serializable {
}
