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
import java.util.function.Consumer;

/**
 * In-memory Kafka consumer bound to {@link InMemoryKafkaBroker}.
 */
public class InMemoryKafkaConsumer implements CfdKafkaConsumer {
    private final String group;

    private final InMemoryKafkaBroker broker;

    /**
     * Creates consumer.
     */
    public InMemoryKafkaConsumer(String group, InMemoryKafkaBroker broker) {
        if (group == null || group.isBlank()) {
            throw new IllegalArgumentException("group must not be blank");
        }
        this.group = group;
        this.broker = Objects.requireNonNull(broker, "broker");
    }

    @Override
    public void subscribe(String topic, Consumer<CfdKafkaMessage<?>> handler) {
        broker.subscribe(topic, handler);
    }

    @Override
    public String group() {
        return group;
    }
}
