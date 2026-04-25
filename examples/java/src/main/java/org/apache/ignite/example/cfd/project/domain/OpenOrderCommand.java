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
import java.util.Objects;

/**
 * Message from order module to trade module for opening a position.
 */
public final class OpenOrderCommand {
    private final String orderId;
    private final String userId;
    private final String symbol;
    private final PositionSide side;
    private final BigDecimal quantity;
    private final BigDecimal price;
    private final BigDecimal marginRate;

    /**
     * Creates open order command.
     */
    public OpenOrderCommand(
            String orderId,
            String userId,
            String symbol,
            PositionSide side,
            BigDecimal quantity,
            BigDecimal price,
            BigDecimal marginRate
    ) {
        this.orderId = requireText(orderId, "orderId");
        this.userId = requireText(userId, "userId");
        this.symbol = requireText(symbol, "symbol");
        this.side = Objects.requireNonNull(side, "side");
        this.quantity = requirePositive(quantity, "quantity");
        this.price = requirePositive(price, "price");
        this.marginRate = requirePositive(marginRate, "marginRate");
    }

    /**
     * Order id.
     */
    public String orderId() {
        return orderId;
    }

    /**
     * User id.
     */
    public String userId() {
        return userId;
    }

    /**
     * Symbol.
     */
    public String symbol() {
        return symbol;
    }

    /**
     * Position side.
     */
    public PositionSide side() {
        return side;
    }

    /**
     * Quantity.
     */
    public BigDecimal quantity() {
        return quantity;
    }

    /**
     * Open price.
     */
    public BigDecimal price() {
        return price;
    }

    /**
     * Margin rate.
     */
    public BigDecimal marginRate() {
        return marginRate;
    }

    private static String requireText(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(field + " must not be blank");
        }
        return value;
    }

    private static BigDecimal requirePositive(BigDecimal value, String field) {
        if (value == null || value.signum() <= 0) {
            throw new IllegalArgumentException(field + " must be positive");
        }
        return value;
    }
}
