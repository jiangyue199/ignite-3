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
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * In-memory CFD trading engine that stores positions and user funds, then revalues account equity according to market price updates.
 */
public class CfdTradingEngine {
    private static final int MARGIN_LEVEL_SCALE = 8;

    private static final BigDecimal ONE = BigDecimal.ONE;

    private static final BigDecimal ZERO = BigDecimal.ZERO;

    private final ConcurrentMap<String, UserAccountState> userAccounts = new ConcurrentHashMap<>();

    private final ConcurrentMap<String, PositionState> openPositions = new ConcurrentHashMap<>();

    private final AtomicLong positionSequence = new AtomicLong();

    private final TradingCostModel tradingCostModel;

    private final RiskControlSettings riskControlSettings;

    private final TradingStateRepository repository;

    /**
     * Creates engine with zero-fee model and no-op persistence.
     */
    public CfdTradingEngine() {
        this(TradingCostModel.noCost(), RiskControlSettings.defaultSettings(), NoopTradingStateRepository.INSTANCE);
    }

    /**
     * Creates engine with configurable cost and risk model.
     */
    public CfdTradingEngine(
            TradingCostModel tradingCostModel,
            RiskControlSettings riskControlSettings,
            TradingStateRepository repository
    ) {
        this.tradingCostModel = Objects.requireNonNull(tradingCostModel, "tradingCostModel");
        this.riskControlSettings = Objects.requireNonNull(riskControlSettings, "riskControlSettings");
        this.repository = Objects.requireNonNull(repository, "repository");
    }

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

        repository.saveAccount(accountOf(userId));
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
        BigDecimal openCommission = tradingCostModel.openCommission(newPosition.notional());
        AccountSnapshot accountSnapshot = accountOf(request.userId());

        BigDecimal requiredFreeMargin = newPosition.requiredMargin().add(openCommission);
        if (accountSnapshot.freeMargin().compareTo(requiredFreeMargin) < 0) {
            throw new IllegalStateException(
                    "Insufficient free margin. Free="
                            + accountSnapshot.freeMargin()
                            + ", required="
                            + requiredFreeMargin
            );
        }

        userAccount.cashBalance = userAccount.cashBalance.subtract(openCommission);

        openPositions.put(newPosition.positionId, newPosition);

        repository.savePosition(newPosition.toSnapshot());
        repository.saveAccount(accountOf(request.userId()));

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
        return onQuoteWithEvents(symbol, marketPrice).updatedAccounts();
    }

    /**
     * Applies latest quote and additionally emits liquidation events when margin level falls below threshold.
     *
     * @param symbol Trading symbol.
     * @param marketPrice Latest market price.
     * @return Update result with account snapshots and liquidation events.
     */
    public synchronized QuoteUpdateResult onQuoteWithEvents(String symbol, BigDecimal marketPrice) {
        requireText(symbol, "symbol");
        requirePositive(marketPrice, "marketPrice");

        Set<String> affectedUsers = new HashSet<>();
        for (PositionState positionState : openPositions.values()) {
            if (positionState.symbol.equals(symbol)) {
                positionState.markPrice = applySpread(positionState.side, marketPrice);
                repository.savePosition(positionState.toSnapshot());
                affectedUsers.add(positionState.userId);
            }
        }

        List<LiquidationEvent> liquidationEvents = new ArrayList<>();
        for (String userId : affectedUsers) {
            liquidationEvents.addAll(liquidateUserPositionsIfNeeded(userId));
            repository.saveAccount(accountOf(userId));
        }

        Map<String, AccountSnapshot> snapshots = new HashMap<>();
        for (String userId : affectedUsers) {
            snapshots.put(userId, accountOf(userId));
        }

        return new QuoteUpdateResult(snapshots, liquidationEvents);
    }

    /**
     * Closes position, realizes PnL into cash balance and removes position from memory.
     *
     * @param positionId Position id.
     * @param closePrice Trade close price.
     */
    public synchronized void closePosition(String positionId, BigDecimal closePrice) {
        closePosition(positionId, closePrice, false);
    }

    /**
     * Applies overnight financing fees to all open positions.
     *
     * @return Charged financing amount by user.
     */
    public synchronized Map<String, BigDecimal> applyOvernightFinancing() {
        Map<String, BigDecimal> chargedByUser = new HashMap<>();
        for (PositionState positionState : openPositions.values()) {
            UserAccountState accountState = userAccounts.get(positionState.userId);
            if (accountState == null) {
                continue;
            }

            BigDecimal funding = tradingCostModel.overnightFunding(positionState.notional());
            if (funding.signum() == 0) {
                continue;
            }

            accountState.cashBalance = accountState.cashBalance.subtract(funding);
            chargedByUser.put(positionState.userId, chargedByUser.getOrDefault(positionState.userId, ZERO).add(funding));
            repository.saveAccount(accountOf(positionState.userId));
        }

        return chargedByUser;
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

        BigDecimal unrealizedPnl = ZERO;
        BigDecimal usedMargin = ZERO;

        for (PositionState positionState : openPositions.values()) {
            if (positionState.userId.equals(userId)) {
                unrealizedPnl = unrealizedPnl.add(positionState.unrealizedPnl(positionState.markPrice));
                usedMargin = usedMargin.add(positionState.requiredMargin());
            }
        }

        BigDecimal equity = accountState.cashBalance.add(unrealizedPnl);
        BigDecimal freeMargin = equity.subtract(usedMargin);
        BigDecimal marginLevel = usedMargin.signum() == 0
                ? ZERO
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

    private List<LiquidationEvent> liquidateUserPositionsIfNeeded(String userId) {
        AccountSnapshot accountSnapshot = accountOf(userId);
        if (!riskControlSettings.shouldLiquidate(accountSnapshot.marginLevel(), accountSnapshot.usedMargin())) {
            return List.of();
        }

        List<PositionState> userPositions = new ArrayList<>();
        for (PositionState positionState : openPositions.values()) {
            if (positionState.userId.equals(userId)) {
                userPositions.add(positionState);
            }
        }
        userPositions.sort(Comparator.comparingLong(PositionState::openedSequence).reversed());

        List<LiquidationEvent> liquidationEvents = new ArrayList<>();
        for (PositionState state : userPositions) {
            LiquidationEvent event = closePosition(state.positionId, state.markPrice, true);
            liquidationEvents.add(event);

            AccountSnapshot refreshed = accountOf(userId);
            if (!riskControlSettings.shouldLiquidate(refreshed.marginLevel(), refreshed.usedMargin())) {
                break;
            }
        }

        return liquidationEvents;
    }

    private LiquidationEvent closePosition(String positionId, BigDecimal closePrice, boolean forced) {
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

        BigDecimal realizedPnl = removedPosition.unrealizedPnl(closePrice);
        BigDecimal closeCommission = tradingCostModel.closeCommission(removedPosition.notional());
        account.cashBalance = account.cashBalance.add(realizedPnl).subtract(closeCommission);

        repository.deletePosition(positionId);
        repository.saveAccount(accountOf(removedPosition.userId));

        if (!forced) {
            return null;
        }

        return new LiquidationEvent(
                removedPosition.positionId,
                removedPosition.userId,
                removedPosition.symbol,
                closePrice,
                realizedPnl,
                closeCommission,
                Instant.now()
        );
    }

    private BigDecimal applySpread(PositionSide side, BigDecimal marketPrice) {
        BigDecimal spread = tradingCostModel.spread();
        if (spread.signum() == 0) {
            return marketPrice;
        }

        if (side == PositionSide.LONG) {
            return marketPrice.subtract(spread);
        }

        return marketPrice.add(spread);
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

    /**
     * Quote update response with updated accounts and liquidation actions.
     */
    public static final class QuoteUpdateResult {
        private final Map<String, AccountSnapshot> updatedAccounts;
        private final List<LiquidationEvent> liquidationEvents;

        public QuoteUpdateResult(Map<String, AccountSnapshot> updatedAccounts, List<LiquidationEvent> liquidationEvents) {
            this.updatedAccounts = Map.copyOf(updatedAccounts);
            this.liquidationEvents = List.copyOf(liquidationEvents);
        }

        public Map<String, AccountSnapshot> updatedAccounts() {
            return updatedAccounts;
        }

        public List<LiquidationEvent> liquidationEvents() {
            return liquidationEvents;
        }
    }

    /**
     * Represents a forced liquidation record.
     */
    public static final class LiquidationEvent {
        private final String positionId;
        private final String userId;
        private final String symbol;
        private final BigDecimal closePrice;
        private final BigDecimal realizedPnl;
        private final BigDecimal closeCommission;
        private final Instant happenedAt;

        private LiquidationEvent(
                String positionId,
                String userId,
                String symbol,
                BigDecimal closePrice,
                BigDecimal realizedPnl,
                BigDecimal closeCommission,
                Instant happenedAt
        ) {
            this.positionId = positionId;
            this.userId = userId;
            this.symbol = symbol;
            this.closePrice = closePrice;
            this.realizedPnl = realizedPnl;
            this.closeCommission = closeCommission;
            this.happenedAt = happenedAt;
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

        public BigDecimal closePrice() {
            return closePrice;
        }

        public BigDecimal realizedPnl() {
            return realizedPnl;
        }

        public BigDecimal closeCommission() {
            return closeCommission;
        }

        public Instant happenedAt() {
            return happenedAt;
        }
    }

    /**
     * Cost model abstraction covering commissions, spread and overnight funding.
     */
    public interface TradingCostModel {
        /**
         * Commission charged at open.
         */
        BigDecimal openCommission(BigDecimal positionNotional);

        /**
         * Commission charged at close.
         */
        BigDecimal closeCommission(BigDecimal positionNotional);

        /**
         * Overnight financing charged periodically.
         */
        BigDecimal overnightFunding(BigDecimal positionNotional);

        /**
         * Price spread applied during mark-to-market.
         */
        BigDecimal spread();

        /**
         * Returns a zero-fee model.
         */
        static TradingCostModel noCost() {
            return RateBasedTradingCostModel.zero();
        }
    }

    /**
     * Simple rate-based implementation of trading cost model.
     */
    public static final class RateBasedTradingCostModel implements TradingCostModel {
        private final BigDecimal openCommissionRate;
        private final BigDecimal closeCommissionRate;
        private final BigDecimal overnightFundingRate;
        private final BigDecimal spread;

        public RateBasedTradingCostModel(
                BigDecimal openCommissionRate,
                BigDecimal closeCommissionRate,
                BigDecimal overnightFundingRate,
                BigDecimal spread
        ) {
            requirePositiveOrZero(openCommissionRate, "openCommissionRate");
            requirePositiveOrZero(closeCommissionRate, "closeCommissionRate");
            requirePositiveOrZero(overnightFundingRate, "overnightFundingRate");
            requirePositiveOrZero(spread, "spread");

            this.openCommissionRate = openCommissionRate;
            this.closeCommissionRate = closeCommissionRate;
            this.overnightFundingRate = overnightFundingRate;
            this.spread = spread;
        }

        public static RateBasedTradingCostModel zero() {
            return new RateBasedTradingCostModel(ZERO, ZERO, ZERO, ZERO);
        }

        @Override
        public BigDecimal openCommission(BigDecimal positionNotional) {
            return positionNotional.multiply(openCommissionRate);
        }

        @Override
        public BigDecimal closeCommission(BigDecimal positionNotional) {
            return positionNotional.multiply(closeCommissionRate);
        }

        @Override
        public BigDecimal overnightFunding(BigDecimal positionNotional) {
            return positionNotional.multiply(overnightFundingRate);
        }

        @Override
        public BigDecimal spread() {
            return spread;
        }
    }

    /**
     * Risk settings for liquidation control.
     */
    public static final class RiskControlSettings {
        private final BigDecimal liquidationMarginLevel;

        public RiskControlSettings(BigDecimal liquidationMarginLevel) {
            requirePositive(liquidationMarginLevel, "liquidationMarginLevel");
            this.liquidationMarginLevel = liquidationMarginLevel;
        }

        public static RiskControlSettings defaultSettings() {
            return new RiskControlSettings(new BigDecimal("0.50"));
        }

        public BigDecimal liquidationMarginLevel() {
            return liquidationMarginLevel;
        }

        boolean shouldLiquidate(BigDecimal marginLevel, BigDecimal usedMargin) {
            if (usedMargin.signum() == 0) {
                return false;
            }

            return marginLevel.compareTo(liquidationMarginLevel) < 0;
        }
    }

    /**
     * Persistence abstraction for account and position snapshots.
     */
    public interface TradingStateRepository {
        /**
         * Saves account snapshot.
         */
        void saveAccount(AccountSnapshot accountSnapshot);

        /**
         * Saves position snapshot.
         */
        void savePosition(PositionSnapshot positionSnapshot);

        /**
         * Deletes position by id.
         */
        void deletePosition(String positionId);
    }

    private enum NoopTradingStateRepository implements TradingStateRepository {
        INSTANCE;

        @Override
        public void saveAccount(AccountSnapshot accountSnapshot) {
            // No-op.
        }

        @Override
        public void savePosition(PositionSnapshot positionSnapshot) {
            // No-op.
        }

        @Override
        public void deletePosition(String positionId) {
            // No-op.
        }
    }

    private static void requireText(String value, String fieldName) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(fieldName + " must not be blank");
        }
    }

    private static void requirePositive(BigDecimal value, String fieldName) {
        if (value == null || value.compareTo(ZERO) <= 0) {
            throw new IllegalArgumentException(fieldName + " must be positive");
        }
    }

    private static void requirePositiveOrZero(BigDecimal value, String fieldName) {
        if (value == null || value.compareTo(ZERO) < 0) {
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

        private BigDecimal notional() {
            return entryPrice.multiply(quantity);
        }

        private long openedSequence() {
            return openedSequence;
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
