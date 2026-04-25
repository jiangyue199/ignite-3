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

package org.apache.ignite.example.cfd.project.domain;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Objects;

/**
 * Event emitted by trade module for clearing settlement.
 */
public final class TradeOpenedEvent {
    private final String orderId;

    private final String userId;

    private final String symbol;

    private final PositionSide side;

    private final BigDecimal quantity;

    private final BigDecimal openPrice;

    private final BigDecimal requiredMargin;

    private final BigDecimal unrealizedPnl;

    private final Instant openedAt;

    /**
     * Creates trade opened event.
     */
    public TradeOpenedEvent(
            String orderId,
            String userId,
            String symbol,
            PositionSide side,
            BigDecimal quantity,
            BigDecimal openPrice,
            BigDecimal requiredMargin,
            BigDecimal unrealizedPnl,
            Instant openedAt
    ) {
        this.orderId = requireText(orderId, "orderId");
        this.userId = requireText(userId, "userId");
        this.symbol = requireText(symbol, "symbol");
        this.side = Objects.requireNonNull(side, "side");
        this.quantity = requirePositive(quantity, "quantity");
        this.openPrice = requirePositive(openPrice, "openPrice");
        this.requiredMargin = requirePositive(requiredMargin, "requiredMargin");
        this.unrealizedPnl = Objects.requireNonNull(unrealizedPnl, "unrealizedPnl");
        this.openedAt = Objects.requireNonNull(openedAt, "openedAt");
    }

    public String orderId() {
        return orderId;
    }

    public String userId() {
        return userId;
    }

    public String symbol() {
        return symbol;
    }

    public PositionSide side() {
        return side;
    }

    public BigDecimal quantity() {
        return quantity;
    }

    public BigDecimal openPrice() {
        return openPrice;
    }

    public BigDecimal requiredMargin() {
        return requiredMargin;
    }

    public BigDecimal unrealizedPnl() {
        return unrealizedPnl;
    }

    public Instant openedAt() {
        return openedAt;
    }

    private static String requireText(String value, String fieldName) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(fieldName + " must not be blank");
        }
        return value;
    }

    private static BigDecimal requirePositive(BigDecimal value, String fieldName) {
        if (value == null || value.signum() <= 0) {
            throw new IllegalArgumentException(fieldName + " must be positive");
        }
        return value;
    }
}
