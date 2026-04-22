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

package org.apache.ignite.example.cfd;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * In-memory CFD trading engine that stores positions and user funds,
 * then revalues account equity according to market price updates.
 */
public class CfdTradingEngine {
    private static final int MARGIN_LEVEL_SCALE = 8;

    private static final BigDecimal ONE = BigDecimal.ONE;

    private final ConcurrentMap<String, UserAccountState> userAccounts = new ConcurrentHashMap<>();

    private final ConcurrentMap<String, PositionState> openPositions = new ConcurrentHashMap<>();

    private final AtomicLong positionSequence = new AtomicLong();

    /**
     * Registers user and stores the initial funds in memory.
     *
     * @param userId User identifier.
     * @param initialBalance Initial cash balance.
     */
    public synchronized void createUser(String userId, BigDecimal initialBalance) {
        requireText(userId, "userId");
        requirePositiveOrZero(initialBalance, "initialBalance");

        UserAccountState previous = userAccounts.putIfAbsent(userId, new UserAccountState(initialBalance));
        if (previous != null) {
            throw new IllegalStateException("User already exists: " + userId);
        }
    }

    /**
     * Opens a CFD position and validates free margin before persisting it in memory.
     *
     * @param request Open position request.
     * @return Generated position id.
     */
    public synchronized String openPosition(OpenPositionRequest request) {
        Objects.requireNonNull(request, "request");
        requireText(request.userId(), "request.userId");
        requireText(request.symbol(), "request.symbol");
        Objects.requireNonNull(request.side(), "request.side");
        requirePositive(request.quantity(), "request.quantity");
        requirePositive(request.entryPrice(), "request.entryPrice");
        requirePositive(request.marginRate(), "request.marginRate");
        requireLessOrEqualToOne(request.marginRate(), "request.marginRate");

        UserAccountState userAccount = userAccounts.get(request.userId());
        if (userAccount == null) {
            throw new IllegalArgumentException("Unknown user: " + request.userId());
        }

        PositionState newPosition = PositionState.from(request, positionSequence.incrementAndGet());
        AccountSnapshot accountSnapshot = accountOf(request.userId());

        if (accountSnapshot.freeMargin().compareTo(newPosition.requiredMargin()) < 0) {
            throw new IllegalStateException(
                    "Insufficient free margin. Free="
                            + accountSnapshot.freeMargin()
                            + ", required="
                            + newPosition.requiredMargin()
            );
        }

        openPositions.put(newPosition.positionId, newPosition);

        return newPosition.positionId;
    }

    /**
     * Applies latest quote for symbol and recalculates affected users' funds.
     *
     * @param symbol Trading symbol.
     * @param marketPrice Latest market price.
     * @return Updated snapshots of users that have open positions for this symbol.
     */
    public synchronized Map<String, AccountSnapshot> onQuote(String symbol, BigDecimal marketPrice) {
        requireText(symbol, "symbol");
        requirePositive(marketPrice, "marketPrice");

        Set<String> affectedUsers = new HashSet<>();
        for (PositionState positionState : openPositions.values()) {
            if (positionState.symbol.equals(symbol)) {
                positionState.markPrice = marketPrice;
                affectedUsers.add(positionState.userId);
            }
        }

        Map<String, AccountSnapshot> snapshots = new HashMap<>();
        for (String userId : affectedUsers) {
            snapshots.put(userId, accountOf(userId));
        }

        return snapshots;
    }

    /**
     * Closes position, realizes PnL into cash balance and removes position from memory.
     *
     * @param positionId Position id.
     * @param closePrice Trade close price.
     */
    public synchronized void closePosition(String positionId, BigDecimal closePrice) {
        requireText(positionId, "positionId");
        requirePositive(closePrice, "closePrice");

        PositionState removedPosition = openPositions.remove(positionId);
        if (removedPosition == null) {
            throw new IllegalArgumentException("Unknown position: " + positionId);
        }

        UserAccountState account = userAccounts.get(removedPosition.userId);
        if (account == null) {
            throw new IllegalStateException("User not found for position: " + removedPosition.userId);
        }

        account.cashBalance = account.cashBalance.add(removedPosition.unrealizedPnl(closePrice));
    }

    /**
     * Returns current account funds snapshot (cash, unrealized PnL, equity and margin values).
     *
     * @param userId User id.
     * @return Account snapshot.
     */
    public synchronized AccountSnapshot accountOf(String userId) {
        requireText(userId, "userId");

        UserAccountState accountState = userAccounts.get(userId);
        if (accountState == null) {
            throw new IllegalArgumentException("Unknown user: " + userId);
        }

        BigDecimal unrealizedPnl = BigDecimal.ZERO;
        BigDecimal usedMargin = BigDecimal.ZERO;

        for (PositionState positionState : openPositions.values()) {
            if (positionState.userId.equals(userId)) {
                unrealizedPnl = unrealizedPnl.add(positionState.unrealizedPnl(positionState.markPrice));
                usedMargin = usedMargin.add(positionState.requiredMargin());
            }
        }

        BigDecimal equity = accountState.cashBalance.add(unrealizedPnl);
        BigDecimal freeMargin = equity.subtract(usedMargin);
        BigDecimal marginLevel = usedMargin.signum() == 0
                ? BigDecimal.ZERO
                : equity.divide(usedMargin, MARGIN_LEVEL_SCALE, RoundingMode.HALF_UP);

        return new AccountSnapshot(userId, accountState.cashBalance, unrealizedPnl, equity, usedMargin, freeMargin, marginLevel);
    }

    /**
     * Returns all open positions for user sorted by creation time.
     *
     * @param userId User id.
     * @return Position snapshots.
     */
    public synchronized List<PositionSnapshot> positionsOf(String userId) {
        requireText(userId, "userId");

        List<PositionSnapshot> snapshots = new ArrayList<>();
        for (PositionState positionState : openPositions.values()) {
            if (positionState.userId.equals(userId)) {
                snapshots.add(positionState.toSnapshot());
            }
        }

        snapshots.sort(Comparator.comparingLong(PositionSnapshot::openedSequence));
        return snapshots;
    }

    /**
     * Trading side.
     */
    public enum PositionSide {
        LONG(1),
        SHORT(-1);

        private final int pnlSign;

        PositionSide(int pnlSign) {
            this.pnlSign = pnlSign;
        }

        BigDecimal applyDirection(BigDecimal priceDiff) {
            return priceDiff.multiply(BigDecimal.valueOf(pnlSign));
        }
    }

    /**
     * Input model for opening a position.
     */
    public static final class OpenPositionRequest {
        private final String userId;
        private final String symbol;
        private final PositionSide side;
        private final BigDecimal quantity;
        private final BigDecimal entryPrice;
        private final BigDecimal marginRate;

        public OpenPositionRequest(
                String userId,
                String symbol,
                PositionSide side,
                BigDecimal quantity,
                BigDecimal entryPrice,
                BigDecimal marginRate
        ) {
            this.userId = userId;
            this.symbol = symbol;
            this.side = side;
            this.quantity = quantity;
            this.entryPrice = entryPrice;
            this.marginRate = marginRate;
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

        public BigDecimal entryPrice() {
            return entryPrice;
        }

        public BigDecimal marginRate() {
            return marginRate;
        }
    }

    /**
     * View model of position state.
     */
    public static final class PositionSnapshot {
        private final String positionId;
        private final String userId;
        private final String symbol;
        private final PositionSide side;
        private final BigDecimal quantity;
        private final BigDecimal entryPrice;
        private final BigDecimal markPrice;
        private final BigDecimal unrealizedPnl;
        private final BigDecimal requiredMargin;
        private final long openedSequence;

        private PositionSnapshot(
                String positionId,
                String userId,
                String symbol,
                PositionSide side,
                BigDecimal quantity,
                BigDecimal entryPrice,
                BigDecimal markPrice,
                BigDecimal unrealizedPnl,
                BigDecimal requiredMargin,
                long openedSequence
        ) {
            this.positionId = positionId;
            this.userId = userId;
            this.symbol = symbol;
            this.side = side;
            this.quantity = quantity;
            this.entryPrice = entryPrice;
            this.markPrice = markPrice;
            this.unrealizedPnl = unrealizedPnl;
            this.requiredMargin = requiredMargin;
            this.openedSequence = openedSequence;
        }

        public String positionId() {
            return positionId;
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

        public BigDecimal entryPrice() {
            return entryPrice;
        }

        public BigDecimal markPrice() {
            return markPrice;
        }

        public BigDecimal unrealizedPnl() {
            return unrealizedPnl;
        }

        public BigDecimal requiredMargin() {
            return requiredMargin;
        }

        public long openedSequence() {
            return openedSequence;
        }
    }

    /**
     * View model of account funds.
     */
    public static final class AccountSnapshot {
        private final String userId;
        private final BigDecimal cashBalance;
        private final BigDecimal unrealizedPnl;
        private final BigDecimal equity;
        private final BigDecimal usedMargin;
        private final BigDecimal freeMargin;
        private final BigDecimal marginLevel;

        private AccountSnapshot(
                String userId,
                BigDecimal cashBalance,
                BigDecimal unrealizedPnl,
                BigDecimal equity,
                BigDecimal usedMargin,
                BigDecimal freeMargin,
                BigDecimal marginLevel
        ) {
            this.userId = userId;
            this.cashBalance = cashBalance;
            this.unrealizedPnl = unrealizedPnl;
            this.equity = equity;
            this.usedMargin = usedMargin;
            this.freeMargin = freeMargin;
            this.marginLevel = marginLevel;
        }

        public String userId() {
            return userId;
        }

        public BigDecimal cashBalance() {
            return cashBalance;
        }

        public BigDecimal unrealizedPnl() {
            return unrealizedPnl;
        }

        public BigDecimal equity() {
            return equity;
        }

        public BigDecimal usedMargin() {
            return usedMargin;
        }

        public BigDecimal freeMargin() {
            return freeMargin;
        }

        public BigDecimal marginLevel() {
            return marginLevel;
        }

        @Override
        public String toString() {
            return "AccountSnapshot{"
                    + "userId='" + userId + '\''
                    + ", cashBalance=" + cashBalance
                    + ", unrealizedPnl=" + unrealizedPnl
                    + ", equity=" + equity
                    + ", usedMargin=" + usedMargin
                    + ", freeMargin=" + freeMargin
                    + ", marginLevel=" + marginLevel
                    + '}';
        }
    }

    private static void requireText(String value, String fieldName) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(fieldName + " must not be blank");
        }
    }

    private static void requirePositive(BigDecimal value, String fieldName) {
        if (value == null || value.compareTo(BigDecimal.ZERO) <= 0) {
            throw new IllegalArgumentException(fieldName + " must be positive");
        }
    }

    private static void requirePositiveOrZero(BigDecimal value, String fieldName) {
        if (value == null || value.compareTo(BigDecimal.ZERO) < 0) {
            throw new IllegalArgumentException(fieldName + " must be positive or zero");
        }
    }

    private static void requireLessOrEqualToOne(BigDecimal value, String fieldName) {
        if (value == null || value.compareTo(ONE) > 0) {
            throw new IllegalArgumentException(fieldName + " must be <= 1");
        }
    }

    private static final class UserAccountState {
        private BigDecimal cashBalance;

        private UserAccountState(BigDecimal cashBalance) {
            this.cashBalance = cashBalance;
        }
    }

    private static final class PositionState {
        private final String positionId;
        private final String userId;
        private final String symbol;
        private final PositionSide side;
        private final BigDecimal quantity;
        private final BigDecimal entryPrice;
        private final BigDecimal marginRate;
        private final long openedSequence;
        private BigDecimal markPrice;

        private PositionState(
                String positionId,
                String userId,
                String symbol,
                PositionSide side,
                BigDecimal quantity,
                BigDecimal entryPrice,
                BigDecimal marginRate,
                long openedSequence
        ) {
            this.positionId = positionId;
            this.userId = userId;
            this.symbol = symbol;
            this.side = side;
            this.quantity = quantity;
            this.entryPrice = entryPrice;
            this.markPrice = entryPrice;
            this.marginRate = marginRate;
            this.openedSequence = openedSequence;
        }

        private static PositionState from(OpenPositionRequest request, long openedSequence) {
            return new PositionState(
                    "pos-" + openedSequence,
                    request.userId(),
                    request.symbol(),
                    request.side(),
                    request.quantity(),
                    request.entryPrice(),
                    request.marginRate(),
                    openedSequence
            );
        }

        private BigDecimal unrealizedPnl(BigDecimal price) {
            BigDecimal priceDiff = price.subtract(entryPrice);
            return side.applyDirection(priceDiff).multiply(quantity);
        }

        private BigDecimal requiredMargin() {
            return entryPrice.multiply(quantity).multiply(marginRate);
        }

        private PositionSnapshot toSnapshot() {
            return new PositionSnapshot(
                    positionId,
                    userId,
                    symbol,
                    side,
                    quantity,
                    entryPrice,
                    markPrice,
                    unrealizedPnl(markPrice),
                    requiredMargin(),
                    openedSequence
            );
        }
    }
}
