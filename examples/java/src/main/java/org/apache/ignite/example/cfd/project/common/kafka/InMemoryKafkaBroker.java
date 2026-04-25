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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

/**
 * In-memory Kafka-like broker for examples and tests.
 */
public class InMemoryKafkaBroker {
    private final Set<String> topics = ConcurrentHashMap.newKeySet();

    private final Map<String, Integer> publishAttemptsByMessageId = new ConcurrentHashMap<>();

    private final Map<String, Integer> failFirstAttemptsByMessageId = new ConcurrentHashMap<>();

    private final Map<String, Integer> publishedMessageCountByTopic = new ConcurrentHashMap<>();

    private final ConcurrentMap<String, CopyOnWriteArrayList<Consumer<CfdKafkaMessage<?>>>> subscribersByTopic =
            new ConcurrentHashMap<>();

    /**
     * Creates topic if absent.
     */
    public void createTopicIfAbsent(String topic) {
        topics.add(requireText(topic, "topic"));
    }

    /**
     * Publishes message to topic and can simulate transient failure for tests.
     */
    public void publish(CfdKafkaMessage<?> message) {
        Objects.requireNonNull(message, "message");
        requireTopicExists(message.topic());

        int currentAttempts = publishAttemptsByMessageId.merge(message.messageId(), 1, Integer::sum);
        int failFirstAttempts = failFirstAttemptsByMessageId.getOrDefault(message.messageId(), 0);
        if (currentAttempts <= failFirstAttempts) {
            throw new IllegalStateException("Simulated transient broker failure for message " + message.messageId());
        }

        publishedMessageCountByTopic.merge(message.topic(), 1, Integer::sum);

        for (Consumer<CfdKafkaMessage<?>> subscriber : subscribersByTopic.getOrDefault(
                message.topic(),
                new CopyOnWriteArrayList<>()
        )) {
            subscriber.accept(message);
        }
    }

    /**
     * Subscribes a handler to topic.
     */
    public void subscribe(String topic, Consumer<CfdKafkaMessage<?>> subscriber) {
        requireTopicExists(topic);
        subscribersByTopic.computeIfAbsent(topic, key -> new CopyOnWriteArrayList<>())
                .add(Objects.requireNonNull(subscriber, "subscriber"));
    }

    /**
     * Configures number of initial publish attempts that should fail for the given message.
     */
    public void failFirstAttempts(String messageId, int attemptsToFail) {
        if (attemptsToFail < 0) {
            throw new IllegalArgumentException("attemptsToFail must be >= 0");
        }

        failFirstAttemptsByMessageId.put(requireText(messageId, "messageId"), attemptsToFail);
    }

    /**
     * Returns total published message count for topic.
     */
    public int publishedCount(String topic) {
        return publishedMessageCountByTopic.getOrDefault(topic, 0);
    }

    /**
     * Re-publishes one copied message for each previously successful publish of the same topic.
     * Useful for testing consumer-side idempotency.
     */
    public void replayTopicMessages(String topic) {
        requireTopicExists(topic);

        int alreadyPublished = publishedMessageCountByTopic.getOrDefault(topic, 0);
        if (alreadyPublished == 0) {
            return;
        }

        List<Consumer<CfdKafkaMessage<?>>> subscribers = new ArrayList<>(
                subscribersByTopic.getOrDefault(topic, new CopyOnWriteArrayList<>())
        );

        for (int i = 0; i < alreadyPublished; i++) {
            CfdKafkaMessage<String> replay = CfdKafkaMessage.newMessage(
                    topic,
                    "replay-" + i,
                    "replay-payload-" + i
            );

            for (Consumer<CfdKafkaMessage<?>> subscriber : subscribers) {
                subscriber.accept(replay);
            }
        }
    }

    private void requireTopicExists(String topic) {
        if (!topics.contains(topic)) {
            throw new IllegalArgumentException("Topic does not exist: " + topic);
        }
    }

    private static String requireText(String value, String fieldName) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(fieldName + " must not be blank");
        }

        return value;
    }
}
