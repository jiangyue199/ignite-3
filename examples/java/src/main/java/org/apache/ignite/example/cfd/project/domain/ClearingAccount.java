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
 * User clearing account for margin and available cash.
 */
public final class ClearingAccount {
    private final String userId;

    private final BigDecimal balance;

    private final BigDecimal reservedMargin;

    /**
     * Creates account.
     */
    public ClearingAccount(String userId, BigDecimal balance, BigDecimal reservedMargin) {
        this.userId = requireText(userId, "userId");
        this.balance = requireNonNull(balance, "balance");
        this.reservedMargin = requireNonNull(reservedMargin, "reservedMargin");
    }

    /**
     * User id.
     */
    public String userId() {
        return userId;
    }

    /**
     * Available balance.
     */
    public BigDecimal balance() {
        return balance;
    }

    /**
     * Reserved margin.
     */
    public BigDecimal reservedMargin() {
        return reservedMargin;
    }

    private static String requireText(String value, String fieldName) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(fieldName + " must not be blank");
        }

        return value;
    }

    private static BigDecimal requireNonNull(BigDecimal value, String fieldName) {
        if (value == null) {
            throw new IllegalArgumentException(fieldName + " must not be null");
        }

        return value;
    }

}
