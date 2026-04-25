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

import com.fasterxml.jackson.databind.ObjectMapper;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.util.Map;
import org.apache.ignite.example.cfd.CfdTradingEngine.AccountSnapshot;
import org.apache.ignite.example.cfd.CfdTradingEngine.OpenPositionRequest;
import org.apache.ignite.example.cfd.CfdTradingEngine.PositionSide;
import org.apache.ignite.example.cfd.CfdTradingEngine.QuoteUpdateResult;
import org.apache.ignite.example.cfd.CfdTradingEngine.RateBasedTradingCostModel;
import org.apache.ignite.example.cfd.CfdTradingEngine.RiskControlSettings;
import org.junit.jupiter.api.Test;

/**
 * Tests for in-memory CFD trading engine.
 */
public class CfdTradingEngineTest {
    @Test
    public void shouldUpdateFundsAfterQuoteAndClose() {
        CfdTradingEngine engine = new CfdTradingEngine();
        engine.createUser("u1", new BigDecimal("10000"));

        String longPosition = engine.openPosition(new OpenPositionRequest(
                "u1",
                "BTCUSD",
                PositionSide.LONG,
                new BigDecimal("0.5"),
                new BigDecimal("60000"),
                new BigDecimal("0.10")
        ));

        AccountSnapshot afterOpen = engine.accountOf("u1");
        assertEquals(0, afterOpen.cashBalance().compareTo(new BigDecimal("10000")));
        assertEquals(0, afterOpen.unrealizedPnl().compareTo(BigDecimal.ZERO));
        assertEquals(0, afterOpen.usedMargin().compareTo(new BigDecimal("3000.000")));

        Map<String, AccountSnapshot> onQuote = engine.onQuote("BTCUSD", new BigDecimal("62000"));
        AccountSnapshot afterQuote = onQuote.get("u1");
        assertEquals(0, afterQuote.unrealizedPnl().compareTo(new BigDecimal("1000.0")));
        assertEquals(0, afterQuote.equity().compareTo(new BigDecimal("11000.0")));

        engine.closePosition(longPosition, new BigDecimal("61500"));
        AccountSnapshot afterClose = engine.accountOf("u1");
        assertEquals(0, afterClose.cashBalance().compareTo(new BigDecimal("10750.0")));
        assertEquals(0, afterClose.usedMargin().compareTo(BigDecimal.ZERO));
        assertEquals(0, afterClose.unrealizedPnl().compareTo(BigDecimal.ZERO));
    }

    @Test
    public void shouldSupportShortPositionMarkToMarket() {
        CfdTradingEngine engine = new CfdTradingEngine();
        engine.createUser("u2", new BigDecimal("5000"));

        engine.openPosition(new OpenPositionRequest(
                "u2",
                "ETHUSD",
                PositionSide.SHORT,
                new BigDecimal("2"),
                new BigDecimal("3000"),
                new BigDecimal("0.2")
        ));

        AccountSnapshot upMove = engine.onQuote("ETHUSD", new BigDecimal("3100")).get("u2");
        assertEquals(0, upMove.unrealizedPnl().compareTo(new BigDecimal("-200")));

        AccountSnapshot downMove = engine.onQuote("ETHUSD", new BigDecimal("2900")).get("u2");
        assertEquals(0, downMove.unrealizedPnl().compareTo(new BigDecimal("200")));
    }

    @Test
    public void shouldRejectPositionWhenMarginIsInsufficient() {
        CfdTradingEngine engine = new CfdTradingEngine();
        engine.createUser("u3", new BigDecimal("1000"));

        IllegalStateException ex = assertThrows(IllegalStateException.class, () -> engine.openPosition(
                new OpenPositionRequest(
                        "u3",
                        "BTCUSD",
                        PositionSide.LONG,
                        new BigDecimal("1"),
                        new BigDecimal("60000"),
                        new BigDecimal("0.5")
                )));

        assertTrue(ex.getMessage().contains("Insufficient free margin"));
    }

    @Test
    public void shouldApplyCommissionsSpreadAndOvernightFunding() {
        InMemoryTradingStateRepository repository = new InMemoryTradingStateRepository();
        CfdTradingEngine engine = new CfdTradingEngine(
                new RateBasedTradingCostModel(
                        new BigDecimal("0.01"),
                        new BigDecimal("0.02"),
                        new BigDecimal("0.005"),
                        new BigDecimal("5")
                ),
                new RiskControlSettings(new BigDecimal("0.2")),
                repository
        );

        engine.createUser("fees", new BigDecimal("1000"));
        String posId = engine.openPosition(new OpenPositionRequest(
                "fees",
                "BTCUSD",
                PositionSide.LONG,
                new BigDecimal("1"),
                new BigDecimal("100"),
                new BigDecimal("0.1")
        ));

        // open commission: 1% of 100 = 1
        assertEquals(0, engine.accountOf("fees").cashBalance().compareTo(new BigDecimal("999.00")));

        // spread for long subtracts 5 from mark price: mark becomes 120 - 5 = 115 => pnl 15
        engine.onQuote("BTCUSD", new BigDecimal("120"));
        assertEquals(0, engine.accountOf("fees").unrealizedPnl().compareTo(new BigDecimal("15")));

        Map<String, BigDecimal> funding = engine.applyOvernightFinancing();
        // overnight: 0.5% of 100 = 0.5
        assertEquals(0, funding.get("fees").compareTo(new BigDecimal("0.500")));
        assertEquals(0, engine.accountOf("fees").cashBalance().compareTo(new BigDecimal("998.500")));

        engine.closePosition(posId, new BigDecimal("130"));
        // close commission: 2% of 100 = 2; realized pnl = 30.
        assertEquals(0, engine.accountOf("fees").cashBalance().compareTo(new BigDecimal("1026.500")));
        assertEquals(0, repository.positionCount());
    }

    @Test
    public void shouldAutoLiquidateWhenMarginLevelFallsTooLow() {
        CfdTradingEngine engine = new CfdTradingEngine(
                RateBasedTradingCostModel.zero(),
                new RiskControlSettings(new BigDecimal("0.5")),
                new InMemoryTradingStateRepository()
        );
        engine.createUser("risk", new BigDecimal("1000"));

        engine.openPosition(new OpenPositionRequest(
                "risk",
                "BTCUSD",
                PositionSide.LONG,
                new BigDecimal("1"),
                new BigDecimal("1000"),
                new BigDecimal("0.5")
        ));

        QuoteUpdateResult result = engine.onQuoteWithEvents("BTCUSD", new BigDecimal("200"));
        assertEquals(1, result.liquidationEvents().size());
        assertEquals(0, engine.positionsOf("risk").size());
        assertEquals(0, engine.accountOf("risk").usedMargin().compareTo(BigDecimal.ZERO));
    }

    @Test
    public void shouldParseWebSocketQuoteAndPushIntoEngine() {
        CfdTradingEngine engine = new CfdTradingEngine();
        engine.createUser("ws", new BigDecimal("1000"));
        engine.openPosition(new OpenPositionRequest(
                "ws",
                "BTCUSD",
                PositionSide.LONG,
                new BigDecimal("1"),
                new BigDecimal("100"),
                new BigDecimal("0.1")
        ));

        WebSocketQuoteSubscriber subscriber = new WebSocketQuoteSubscriber(engine, new ObjectMapper());
        QuoteUpdateResult result = subscriber.onMessage("{\"symbol\":\"BTCUSD\",\"price\":130}");

        assertEquals(0, result.updatedAccounts().get("ws").unrealizedPnl().compareTo(new BigDecimal("30")));
    }

    @Test
    public void shouldRejectBlankWebSocketPayload() {
        WebSocketQuoteSubscriber subscriber = new WebSocketQuoteSubscriber(new CfdTradingEngine(), new ObjectMapper());
        IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> subscriber.onMessage(" "));
        assertTrue(ex.getMessage().contains("textMessage"));
    }
}
