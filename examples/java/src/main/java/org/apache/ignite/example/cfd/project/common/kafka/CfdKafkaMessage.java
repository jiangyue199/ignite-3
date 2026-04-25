/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.ignite.example.cfd.project.common.kafka;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * Kafka-like message envelope used by CFD modules.
 */
public final class CfdKafkaMessage<T> {
    private final String messageId;

    private final String topic;

    private final String key;

    private final T payload;

    private final Instant createdAt;

    /**
     * Creates message envelope.
     */
    public CfdKafkaMessage(String messageId, String topic, String key, T payload, Instant createdAt) {
        this.messageId = requireText(messageId, "messageId");
        this.topic = requireText(topic, "topic");
        this.key = requireText(key, "key");
        this.payload = Objects.requireNonNull(payload, "payload");
        this.createdAt = Objects.requireNonNull(createdAt, "createdAt");
    }

    /**
     * Creates a new message with generated message id.
     */
    public static <T> CfdKafkaMessage<T> newMessage(String topic, String key, T payload) {
        return new CfdKafkaMessage<>(UUID.randomUUID().toString(), topic, key, payload, Instant.now());
    }

    /**
     * Message identifier for idempotency.
     */
    public String messageId() {
        return messageId;
    }

    /**
     * Topic name.
     */
    public String topic() {
        return topic;
    }

    /**
     * Message key.
     */
    public String key() {
        return key;
    }

    /**
     * Message body.
     */
    public T payload() {
        return payload;
    }

    /**
     * Created timestamp.
     */
    public Instant createdAt() {
        return createdAt;
    }

    private static String requireText(String value, String fieldName) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(fieldName + " must not be blank");
        }

        return value;
    }
}
