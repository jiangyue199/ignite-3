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

import java.time.Instant;
import java.util.Objects;

/**
 * Order aggregate state in order module.
 */
public final class OrderRecord {
    private final String orderId;

    private final String userId;

    private OrderStatus status;

    private final Instant createdAt;

    /**
     * Creates order record.
     */
    public OrderRecord(String orderId, String userId, OrderStatus status, Instant createdAt) {
        if (orderId == null || orderId.isBlank()) {
            throw new IllegalArgumentException("orderId must not be blank");
        }
        if (userId == null || userId.isBlank()) {
            throw new IllegalArgumentException("userId must not be blank");
        }
        this.orderId = orderId;
        this.userId = userId;
        this.status = Objects.requireNonNull(status, "status");
        this.createdAt = Objects.requireNonNull(createdAt, "createdAt");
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
     * Current status.
     */
    public OrderStatus status() {
        return status;
    }

    /**
     * Created time.
     */
    public Instant createdAt() {
        return createdAt;
    }

    /**
     * Marks order as opened.
     */
    public void markOpened() {
        this.status = OrderStatus.OPEN_SUCCEEDED;
    }

    /**
     * Updates status and returns same instance.
     */
    public OrderRecord withStatus(OrderStatus newStatus) {
        this.status = Objects.requireNonNull(newStatus, "newStatus");
        return this;
    }
}
