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
 * Event indicating trade module opened position successfully.
 */
public final class OrderOpenedEvent {
    private final String orderId;
    private final String userId;
    private final String positionId;
    private final BigDecimal margin;
    private final BigDecimal unrealizedPnl;
    private final OrderStatus status;
    private final Instant occurredAt;

    /**
     * Creates order opened event.
     */
    public OrderOpenedEvent(
            String orderId,
            String userId,
            String positionId,
            BigDecimal margin,
            BigDecimal unrealizedPnl,
            OrderStatus status,
            Instant occurredAt
    ) {
        this.orderId = requireText(orderId, "orderId");
        this.userId = requireText(userId, "userId");
        this.positionId = requireText(positionId, "positionId");
        this.margin = requirePositiveOrZero(margin, "margin");
        this.unrealizedPnl = Objects.requireNonNull(unrealizedPnl, "unrealizedPnl");
        this.status = Objects.requireNonNull(status, "status");
        this.occurredAt = Objects.requireNonNull(occurredAt, "occurredAt");
    }

    public String orderId() {
        return orderId;
    }

    public String userId() {
        return userId;
    }

    public String positionId() {
        return positionId;
    }

    public BigDecimal margin() {
        return margin;
    }

    public BigDecimal unrealizedPnl() {
        return unrealizedPnl;
    }

    public OrderStatus status() {
        return status;
    }

    public Instant occurredAt() {
        return occurredAt;
    }

    private static String requireText(String value, String fieldName) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(fieldName + " must not be blank");
        }
        return value;
    }

    private static BigDecimal requirePositive(BigDecimal value, String fieldName) {
        if (value == null || value.compareTo(BigDecimal.ZERO) <= 0) {
            throw new IllegalArgumentException(fieldName + " must be positive");
        }
        return value;
    }

    private static BigDecimal requirePositiveOrZero(BigDecimal value, String fieldName) {
        if (value == null || value.compareTo(BigDecimal.ZERO) < 0) {
            throw new IllegalArgumentException(fieldName + " must be positive or zero");
        }
        return value;
    }
}
