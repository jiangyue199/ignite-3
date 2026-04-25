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

import java.math.BigDecimal;
import org.apache.ignite.example.cfd.project.clearing.ClearingModule;
import org.apache.ignite.example.cfd.project.common.kafka.CfdKafkaConsumer;
import org.apache.ignite.example.cfd.project.common.kafka.CfdKafkaTopics;
import org.apache.ignite.example.cfd.project.common.kafka.InMemoryKafkaAdmin;
import org.apache.ignite.example.cfd.project.common.kafka.InMemoryKafkaBroker;
import org.apache.ignite.example.cfd.project.common.kafka.InMemoryKafkaConsumer;
import org.apache.ignite.example.cfd.project.common.kafka.InMemoryProcessedMessageStore;
import org.apache.ignite.example.cfd.project.common.kafka.InMemoryReliableKafkaProducer;
import org.apache.ignite.example.cfd.project.domain.OpenOrderRequest;
import org.apache.ignite.example.cfd.project.order.OrderModule;
import org.apache.ignite.example.cfd.project.order.SimpleOrderRiskChecker;
import org.apache.ignite.example.cfd.project.trade.TradeModule;

/**
 * End-to-end CFD project application wiring order/trade/clearing modules.
 */
public class CfdProjectApp {
    /**
     * Runs CFD modules end-to-end.
     */
    public static void main(String[] args) {
        InMemoryKafkaBroker broker = new InMemoryKafkaBroker();
        InMemoryKafkaAdmin admin = new InMemoryKafkaAdmin(broker);
        admin.ensureDefaultTopics();

        InMemoryReliableKafkaProducer producer = new InMemoryReliableKafkaProducer(broker, 3);

        CfdKafkaConsumer rawTradeConsumer = new InMemoryKafkaConsumer("trade-group", broker);
        CfdKafkaConsumer rawClearingConsumer = new InMemoryKafkaConsumer("clearing-group", broker);
        CfdKafkaConsumer rawOrderConsumer = new InMemoryKafkaConsumer("order-group", broker);

        CfdKafkaConsumer tradeConsumer = rawTradeConsumer;
        CfdKafkaConsumer clearingConsumer = rawClearingConsumer;
        CfdKafkaConsumer orderConsumer = rawOrderConsumer;

        OrderModule orderModule = new OrderModule(new SimpleOrderRiskChecker(), producer);
        TradeModule tradeModule = new TradeModule(
                tradeConsumer,
                producer,
                new InMemoryProcessedMessageStore()
        );
        ClearingModule clearingModule = new ClearingModule(clearingConsumer);
        clearingModule.registerAccount("user-1", new BigDecimal("100000"));

        orderConsumer.subscribe(CfdKafkaTopics.ORDER_OPEN_SUCCEEDED, orderModule::onOrderOpened);
        tradeModule.start();
        clearingModule.start();

        OpenOrderRequest appRequest = new OpenOrderRequest(
                "order-1",
                "user-1",
                "BTCUSD",
                OpenOrderRequest.Side.BUY,
                new BigDecimal("1"),
                new BigDecimal("60000"),
                new BigDecimal("0.10")
        );

        String orderId = orderModule.submitOpenOrder(appRequest);

        System.out.println("Order status: " + orderModule.order(orderId).status());
        System.out.println("Opened position: " + tradeModule.positionByOrderId(orderId));
        System.out.println("Clearing account: " + clearingModule.accountOf("user-1"));
    }
}
