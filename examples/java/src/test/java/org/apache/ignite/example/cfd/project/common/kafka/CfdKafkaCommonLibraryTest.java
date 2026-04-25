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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/**
 * Tests for CFD common Kafka library.
 */
public class CfdKafkaCommonLibraryTest {
    @Test
    public void shouldRetryAndPublishOnceWhenBrokerHasTransientFailure() {
        InMemoryKafkaBroker broker = new InMemoryKafkaBroker();
        broker.createTopicIfAbsent(CfdKafkaTopics.ORDER_OPEN_REQUESTED);

        InMemoryReliableKafkaProducer producer = new InMemoryReliableKafkaProducer(broker, 3);
        CfdKafkaMessage<String> message = new CfdKafkaMessage<>(
                UUID.randomUUID().toString(),
                CfdKafkaTopics.ORDER_OPEN_REQUESTED,
                "order-1",
                "payload",
                Instant.now()
        );
        broker.failFirstAttempts(message.messageId(), 1);

        producer.sendReliable(message);

        assertEquals(1, broker.publishedCount(CfdKafkaTopics.ORDER_OPEN_REQUESTED));
    }

    @Test
    public void shouldKeepProducerIdempotentOnDuplicateSend() {
        InMemoryKafkaBroker broker = new InMemoryKafkaBroker();
        broker.createTopicIfAbsent(CfdKafkaTopics.ORDER_OPEN_REQUESTED);

        InMemoryReliableKafkaProducer producer = new InMemoryReliableKafkaProducer(broker, 3);
        CfdKafkaMessage<String> message = new CfdKafkaMessage<>(
                "msg-1",
                CfdKafkaTopics.ORDER_OPEN_REQUESTED,
                "order-1",
                "payload",
                Instant.now()
        );

        producer.sendReliable(message);
        producer.sendReliable(message);

        assertEquals(1, broker.publishedCount(CfdKafkaTopics.ORDER_OPEN_REQUESTED));
    }

    @Test
    public void shouldApplyConsumerIdempotencyByGroup() {
        InMemoryKafkaBroker broker = new InMemoryKafkaBroker();
        broker.createTopicIfAbsent(CfdKafkaTopics.ORDER_OPEN_REQUESTED);

        InMemoryKafkaConsumer baseConsumer = new InMemoryKafkaConsumer("trade-group", broker);
        IdempotentKafkaConsumer idempotentConsumer = new IdempotentKafkaConsumer(baseConsumer, new InMemoryProcessedMessageStore());
        AtomicInteger handledCount = new AtomicInteger();
        idempotentConsumer.subscribe(CfdKafkaTopics.ORDER_OPEN_REQUESTED, msg -> handledCount.incrementAndGet());

        CfdKafkaMessage<String> message = new CfdKafkaMessage<>(
                "same-msg",
                CfdKafkaTopics.ORDER_OPEN_REQUESTED,
                "key",
                "body",
                Instant.now()
        );
        broker.publish(message);
        broker.publish(message);

        assertEquals(1, handledCount.get());
    }

    @Test
    public void shouldPublishOutboxEventsAndRemoveFromStore() {
        InMemoryKafkaBroker broker = new InMemoryKafkaBroker();
        broker.createTopicIfAbsent(CfdKafkaTopics.ORDER_OPEN_REQUESTED);

        InMemoryOutboxStore outboxStore = new InMemoryOutboxStore();
        CfdKafkaMessage<String> message = CfdKafkaMessage.newMessage(
                CfdKafkaTopics.ORDER_OPEN_REQUESTED,
                "k1",
                "body"
        );
        outboxStore.append(new OutboxEvent("event-1", message));

        OutboxPublisher publisher = new OutboxPublisher(outboxStore, new InMemoryReliableKafkaProducer(broker, 3));
        publisher.publishPending();

        assertEquals(1, broker.publishedCount(CfdKafkaTopics.ORDER_OPEN_REQUESTED));
        assertEquals(0, outboxStore.pendingEvents().size());
    }

    @Test
    public void shouldFailWhenTopicMissing() {
        InMemoryKafkaBroker broker = new InMemoryKafkaBroker();
        InMemoryReliableKafkaProducer producer = new InMemoryReliableKafkaProducer(broker, 2);

        CfdKafkaMessage<String> message = CfdKafkaMessage.newMessage("missing-topic", "k", "v");
        assertThrows(IllegalStateException.class, () -> producer.sendReliable(message));
    }
}
