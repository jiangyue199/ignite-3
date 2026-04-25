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
 * Topic admin backed by in-memory broker.
 */
public class InMemoryKafkaAdmin implements CfdKafkaAdmin {
    private final InMemoryKafkaBroker broker;

    /**
     * Creates admin wrapper.
     */
    public InMemoryKafkaAdmin(InMemoryKafkaBroker broker) {
        this.broker = Objects.requireNonNull(broker, "broker");
    }

    @Override
    public void createTopicIfAbsent(String topic) {
        broker.createTopicIfAbsent(topic);
    }

    /**
     * Ensures all CFD topics exist.
     */
    public void ensureDefaultTopics() {
        List<String> topics = List.of(
                CfdKafkaTopics.ORDER_OPEN_REQUESTED,
                CfdKafkaTopics.ORDER_OPEN_SUCCEEDED,
                CfdKafkaTopics.TRADE_OPENED
        );

        for (String topic : topics) {
            createTopicIfAbsent(topic);
        }
    }
}
