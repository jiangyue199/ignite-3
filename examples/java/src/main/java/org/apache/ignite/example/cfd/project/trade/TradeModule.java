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

package org.apache.ignite.example.cfd.project.trade;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.ignite.example.cfd.project.common.kafka.CfdKafkaConsumer;
import org.apache.ignite.example.cfd.project.common.kafka.CfdKafkaMessage;
import org.apache.ignite.example.cfd.project.common.kafka.CfdKafkaProducer;
import org.apache.ignite.example.cfd.project.common.kafka.CfdKafkaTopics;
import org.apache.ignite.example.cfd.project.common.kafka.IdempotentKafkaConsumer;
import org.apache.ignite.example.cfd.project.common.kafka.ProcessedMessageStore;
import org.apache.ignite.example.cfd.project.domain.OpenOrderCommand;
import org.apache.ignite.example.cfd.project.domain.OrderOpenedEvent;
import org.apache.ignite.example.cfd.project.domain.OrderStatus;
import org.apache.ignite.example.cfd.project.domain.TradeOpenedEvent;
import org.apache.ignite.example.cfd.project.domain.TradePositionRecord;

/**
 * Trade module consumes order-open commands and performs open-position processing.
 */
public class TradeModule {
    private final IdempotentKafkaConsumer commandConsumer;

    private final CfdKafkaProducer producer;

    private final Map<String, TradePositionRecord> positionTable = new ConcurrentHashMap<>();

    /**
     * Creates trade module.
     */
    public TradeModule(
            CfdKafkaConsumer commandConsumer,
            CfdKafkaProducer producer,
            ProcessedMessageStore processedMessageStore
    ) {
        this.commandConsumer = new IdempotentKafkaConsumer(
                Objects.requireNonNull(commandConsumer, "commandConsumer"),
                Objects.requireNonNull(processedMessageStore, "processedMessageStore")
        );
        this.producer = Objects.requireNonNull(producer, "producer");
    }

    /**
     * Subscribes the module on open-order command topic.
     */
    public void start() {
        commandConsumer.subscribe(CfdKafkaTopics.ORDER_OPEN_REQUESTED, message -> {
            OpenOrderCommand command = (OpenOrderCommand) message.payload();
            TradePositionRecord tradeRecord = openPosition(command);

            TradeOpenedEvent tradeOpenedEvent = new TradeOpenedEvent(
                    command.orderId(),
                    command.userId(),
                    command.symbol(),
                    command.side(),
                    command.quantity(),
                    command.price(),
                    tradeRecord.requiredMargin(),
                    tradeRecord.unrealizedPnl(),
                    Instant.now()
            );
            producer.send(CfdKafkaMessage.newMessage(
                    CfdKafkaTopics.TRADE_OPENED,
                    command.orderId(),
                    tradeOpenedEvent
            ));

            OrderOpenedEvent orderOpenedEvent = new OrderOpenedEvent(
                    command.orderId(),
                    command.userId(),
                    tradeRecord.positionId(),
                    tradeRecord.requiredMargin(),
                    tradeRecord.unrealizedPnl(),
                    OrderStatus.OPEN_SUCCEEDED,
                    Instant.now()
            );
            producer.send(CfdKafkaMessage.newMessage(
                    CfdKafkaTopics.ORDER_OPEN_SUCCEEDED,
                    command.orderId(),
                    orderOpenedEvent
            ));
        });
    }

    /**
     * Returns stored trade position by order id.
     */
    public TradePositionRecord positionByOrderId(String orderId) {
        return positionTable.get(orderId);
    }

    private TradePositionRecord openPosition(OpenOrderCommand command) {
        BigDecimal notional = command.quantity().multiply(command.price());
        BigDecimal margin = notional.multiply(command.marginRate());
        BigDecimal unrealizedPnl = BigDecimal.ZERO.setScale(2, RoundingMode.HALF_UP);

        TradePositionRecord record = new TradePositionRecord(
                "position-" + command.orderId(),
                command.orderId(),
                command.userId(),
                command.symbol(),
                command.quantity(),
                command.price(),
                margin,
                unrealizedPnl
        );
        positionTable.put(command.orderId(), record);
        return record;
    }
}
