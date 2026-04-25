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

/**
 * Open position record persisted by trade module.
 */
public final class TradePositionRecord {
    private final String positionId;

    private final String orderId;

    private final String userId;

    private final String symbol;

    private final BigDecimal quantity;

    private final BigDecimal entryPrice;

    private final BigDecimal requiredMargin;

    private final BigDecimal unrealizedPnl;

    /**
     * Creates position record.
     */
    public TradePositionRecord(
            String positionId,
            String orderId,
            String userId,
            String symbol,
            BigDecimal quantity,
            BigDecimal entryPrice,
            BigDecimal requiredMargin,
            BigDecimal unrealizedPnl
    ) {
        this.positionId = positionId;
        this.orderId = orderId;
        this.userId = userId;
        this.symbol = symbol;
        this.quantity = quantity;
        this.entryPrice = entryPrice;
        this.requiredMargin = requiredMargin;
        this.unrealizedPnl = unrealizedPnl;
    }

    /**
     * Position id.
     */
    public String positionId() {
        return positionId;
    }

    /**
     * Source order id.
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
     * Trading symbol.
     */
    public String symbol() {
        return symbol;
    }

    /**
     * Quantity.
     */
    public BigDecimal quantity() {
        return quantity;
    }

    /**
     * Entry price.
     */
    public BigDecimal entryPrice() {
        return entryPrice;
    }

    /**
     * Required margin.
     */
    public BigDecimal requiredMargin() {
        return requiredMargin;
    }

    /**
     * Current unrealized pnl.
     */
    public BigDecimal unrealizedPnl() {
        return unrealizedPnl;
    }
}
