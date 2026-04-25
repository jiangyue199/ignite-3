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

import java.util.List;
import java.util.Objects;

/**
 * Publishes outbox events to Kafka and marks them as published.
 */
public class OutboxPublisher {
    private final OutboxStore outboxStore;

    private final CfdKafkaProducer producer;

    /**
     * Creates outbox publisher.
     */
    public OutboxPublisher(OutboxStore outboxStore, CfdKafkaProducer producer) {
        this.outboxStore = Objects.requireNonNull(outboxStore, "outboxStore");
        this.producer = Objects.requireNonNull(producer, "producer");
    }

    /**
     * Publishes all currently pending events.
     */
    public void publishPending() {
        List<OutboxEvent> events = outboxStore.pendingEvents();
        for (OutboxEvent event : events) {
            producer.send(event.message());
            outboxStore.markPublished(event.eventId());
        }
    }
}
