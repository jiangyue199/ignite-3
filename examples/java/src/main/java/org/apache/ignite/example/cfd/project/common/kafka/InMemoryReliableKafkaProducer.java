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

import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Reliable producer with retry and producer-side idempotency.
 */
public class InMemoryReliableKafkaProducer implements CfdKafkaProducer {
    private final InMemoryKafkaBroker broker;

    private final int maxRetries;

    private final Set<String> sentMessageIds = ConcurrentHashMap.newKeySet();

    /**
     * Creates reliable producer.
     */
    public InMemoryReliableKafkaProducer(InMemoryKafkaBroker broker, int maxRetries) {
        this.broker = Objects.requireNonNull(broker, "broker");
        if (maxRetries < 1) {
            throw new IllegalArgumentException("maxRetries must be >= 1");
        }
        this.maxRetries = maxRetries;
    }

    @Override
    public void send(CfdKafkaMessage<?> message) {
        Objects.requireNonNull(message, "message");

        if (!sentMessageIds.add(message.messageId())) {
            return;
        }

        int attempts = 0;
        RuntimeException lastError = null;
        while (attempts < maxRetries) {
            attempts++;
            try {
                broker.publish(message);
                return;
            } catch (RuntimeException e) {
                lastError = e;
            }
        }

        sentMessageIds.remove(message.messageId());
        throw new IllegalStateException("Failed to send message after retries: " + message.messageId(), lastError);
    }
}
