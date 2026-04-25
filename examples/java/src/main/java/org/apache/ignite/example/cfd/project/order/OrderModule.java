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

package org.apache.ignite.example.cfd.project.order;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.ignite.example.cfd.project.common.kafka.CfdKafkaMessage;
import org.apache.ignite.example.cfd.project.common.kafka.CfdKafkaProducer;
import org.apache.ignite.example.cfd.project.common.kafka.CfdKafkaTopics;
import org.apache.ignite.example.cfd.project.domain.OpenOrderCommand;
import org.apache.ignite.example.cfd.project.domain.OpenOrderRequest;
import org.apache.ignite.example.cfd.project.domain.OrderRecord;
import org.apache.ignite.example.cfd.project.domain.OrderStatus;
import org.apache.ignite.example.cfd.project.domain.OrderOpenedEvent;

/**
 * Order module that receives app requests, applies risk checks and emits open-order commands.
 */
public class OrderModule {
    private final OrderRiskChecker riskChecker;

    private final CfdKafkaProducer producer;

    private final Map<String, OrderRecord> ordersById = new ConcurrentHashMap<>();

    /**
     * Creates order module.
     */
    public OrderModule(OrderRiskChecker riskChecker, CfdKafkaProducer producer) {
        this.riskChecker = Objects.requireNonNull(riskChecker, "riskChecker");
        this.producer = Objects.requireNonNull(producer, "producer");
    }

    /**
     * Handles app open-order request.
     */
    public String submitOpenOrder(OpenOrderRequest request) {
        Objects.requireNonNull(request, "request");

        String orderId = UUID.randomUUID().toString();
        if (!riskChecker.allow(request)) {
            ordersById.put(orderId, new OrderRecord(orderId, request.userId(), OrderStatus.REJECTED, Instant.now()));
            throw new IllegalStateException("Risk validation rejected order");
        }

        ordersById.put(orderId, new OrderRecord(orderId, request.userId(), OrderStatus.CREATED, Instant.now()));

        OpenOrderCommand command = new OpenOrderCommand(
                orderId,
                request.userId(),
                request.symbol(),
                request.side().toPositionSide(),
                request.quantity(),
                request.price(),
                request.marginRate()
        );

        CfdKafkaMessage<OpenOrderCommand> message = CfdKafkaMessage.newMessage(
                CfdKafkaTopics.ORDER_OPEN_REQUESTED,
                orderId,
                command
        );
        producer.sendReliable(message);

        return orderId;
    }

    /**
     * Handles open succeeded event from trade module.
     */
    public void onOrderOpened(CfdKafkaMessage<?> message) {
        Objects.requireNonNull(message, "message");
        OrderOpenedEvent event = castPayload(message, OrderOpenedEvent.class);
        ordersById.compute(event.orderId(), (id, previous) -> previous == null
                ? new OrderRecord(id, event.userId(), OrderStatus.OPEN_SUCCEEDED, Instant.now())
                : previous.withStatus(OrderStatus.OPEN_SUCCEEDED));
    }

    /**
     * Returns order snapshot.
     */
    public OrderRecord order(String orderId) {
        return ordersById.get(orderId);
    }

    private static <T> T castPayload(CfdKafkaMessage<?> message, Class<T> expectedType) {
        Object payload = message.payload();
        if (!expectedType.isInstance(payload)) {
            throw new IllegalArgumentException("Unexpected payload type: " + payload.getClass().getName());
        }
        return expectedType.cast(payload);
    }
}
