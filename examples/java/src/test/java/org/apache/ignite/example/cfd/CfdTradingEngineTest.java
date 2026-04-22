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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.util.Map;
import org.apache.ignite.example.cfd.CfdTradingEngine.AccountSnapshot;
import org.apache.ignite.example.cfd.CfdTradingEngine.OpenPositionRequest;
import org.apache.ignite.example.cfd.CfdTradingEngine.PositionSide;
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
}
