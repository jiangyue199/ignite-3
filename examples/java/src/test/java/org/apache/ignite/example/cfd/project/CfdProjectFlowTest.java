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

package org.apache.ignite.example.cfd.project;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import java.math.BigDecimal;
import org.apache.ignite.example.cfd.project.clearing.ClearingModule;
import org.apache.ignite.example.cfd.project.common.kafka.CfdKafkaTopics;
import org.apache.ignite.example.cfd.project.common.kafka.IdempotentKafkaConsumer;
import org.apache.ignite.example.cfd.project.common.kafka.InMemoryKafkaAdmin;
import org.apache.ignite.example.cfd.project.common.kafka.InMemoryKafkaBroker;
import org.apache.ignite.example.cfd.project.common.kafka.InMemoryKafkaConsumer;
import org.apache.ignite.example.cfd.project.common.kafka.InMemoryProcessedMessageStore;
import org.apache.ignite.example.cfd.project.common.kafka.InMemoryReliableKafkaProducer;
import org.apache.ignite.example.cfd.project.domain.OpenOrderCommand;
import org.apache.ignite.example.cfd.project.domain.OpenOrderRequest;
import org.apache.ignite.example.cfd.project.domain.OrderStatus;
import org.apache.ignite.example.cfd.project.order.OrderModule;
import org.apache.ignite.example.cfd.project.order.SimpleOrderRiskChecker;
import org.apache.ignite.example.cfd.project.trade.TradeModule;
import org.junit.jupiter.api.Test;

/**
 * End-to-end flow tests for order/trade/clearing modules.
 */
public class CfdProjectFlowTest {
    @Test
    public void shouldProcessOpenOrderEndToEndAndKeepIdempotency() {
        InMemoryKafkaBroker broker = new InMemoryKafkaBroker();
        new InMemoryKafkaAdmin(broker).ensureDefaultTopics();

        InMemoryReliableKafkaProducer producer = new InMemoryReliableKafkaProducer(broker, 3);

        InMemoryKafkaConsumer tradeRawConsumer = new InMemoryKafkaConsumer("trade-group", broker);
        InMemoryKafkaConsumer clearingRawConsumer = new InMemoryKafkaConsumer("clearing-group", broker);
        InMemoryKafkaConsumer orderRawConsumer = new InMemoryKafkaConsumer("order-group", broker);

        TradeModule tradeModule = new TradeModule(
                new IdempotentKafkaConsumer(tradeRawConsumer, new InMemoryProcessedMessageStore()),
                producer,
                new InMemoryProcessedMessageStore()
        );
        ClearingModule clearingModule = new ClearingModule(
                new IdempotentKafkaConsumer(clearingRawConsumer, new InMemoryProcessedMessageStore())
        );
        clearingModule.registerAccount("u1", new BigDecimal("100000"));

        OrderModule orderModule = new OrderModule(new SimpleOrderRiskChecker(), producer);
        orderRawConsumer.subscribe(CfdKafkaTopics.ORDER_OPEN_SUCCEEDED, orderModule::onOrderOpened);

        tradeModule.start();
        clearingModule.start();

        OpenOrderRequest request = new OpenOrderRequest(
                "external-order-1",
                "u1",
                "BTCUSD",
                OpenOrderRequest.Side.BUY,
                new BigDecimal("1"),
                new BigDecimal("60000"),
                new BigDecimal("0.10")
        );

        String orderId = orderModule.submitOpenOrder(request);

        assertNotNull(tradeModule.positionByOrderId(orderId));
        assertEquals(OrderStatus.OPEN_SUCCEEDED, orderModule.order(orderId).status());
        assertEquals(0, clearingModule.accountOf("u1").balance().compareTo(new BigDecimal("94000.0")));
        assertEquals(0, clearingModule.accountOf("u1").reservedMargin().compareTo(new BigDecimal("6000.0")));
    }
}
