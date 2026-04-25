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

package org.apache.ignite.example.cfd.project.clearing;

import java.math.BigDecimal;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.ignite.example.cfd.project.common.kafka.CfdKafkaConsumer;
import org.apache.ignite.example.cfd.project.common.kafka.CfdKafkaMessage;
import org.apache.ignite.example.cfd.project.common.kafka.CfdKafkaTopics;
import org.apache.ignite.example.cfd.project.domain.ClearingAccount;
import org.apache.ignite.example.cfd.project.domain.TradeOpenedEvent;

/**
 * Clearing module that consumes opened-trade events and reserves margin.
 */
public class ClearingModule {
    private final CfdKafkaConsumer consumer;

    private final Map<String, ClearingAccount> accountsByUserId = new ConcurrentHashMap<>();

    /**
     * Creates clearing module.
     */
    public ClearingModule(CfdKafkaConsumer consumer) {
        this.consumer = Objects.requireNonNull(consumer, "consumer");
    }

    /**
     * Registers user clearing account.
     */
    public void registerAccount(String userId, BigDecimal balance) {
        if (userId == null || userId.isBlank()) {
            throw new IllegalArgumentException("userId must not be blank");
        }
        if (balance == null || balance.compareTo(BigDecimal.ZERO) < 0) {
            throw new IllegalArgumentException("balance must be >= 0");
        }

        accountsByUserId.put(userId, new ClearingAccount(userId, balance, BigDecimal.ZERO));
    }

    /**
     * Starts trade-opened event consumption.
     */
    public void start() {
        consumer.subscribe(CfdKafkaTopics.TRADE_OPENED, this::onTradeOpened);
    }

    /**
     * Returns account view.
     */
    public ClearingAccount accountOf(String userId) {
        return accountsByUserId.get(userId);
    }

    private void onTradeOpened(CfdKafkaMessage<?> message) {
        TradeOpenedEvent event = (TradeOpenedEvent) message.payload();

        accountsByUserId.compute(event.userId(), (userId, oldValue) -> {
            if (oldValue == null) {
                throw new IllegalStateException("Clearing account missing for user: " + userId);
            }

            BigDecimal newBalance = oldValue.balance().subtract(event.requiredMargin());
            if (newBalance.compareTo(BigDecimal.ZERO) < 0) {
                throw new IllegalStateException("Insufficient clearing balance for user: " + userId);
            }

            BigDecimal newReserved = oldValue.reservedMargin().add(event.requiredMargin());
            return new ClearingAccount(userId, newBalance, newReserved);
        });
    }
}
