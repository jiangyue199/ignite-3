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
import java.util.Map;
import org.apache.ignite.example.cfd.CfdTradingEngine.AccountSnapshot;
import org.apache.ignite.example.cfd.CfdTradingEngine.OpenPositionRequest;
import org.apache.ignite.example.cfd.CfdTradingEngine.PositionSide;
import org.apache.ignite.example.cfd.CfdTradingEngine.QuoteUpdateResult;
import org.apache.ignite.example.cfd.CfdTradingEngine.RateBasedTradingCostModel;
import org.apache.ignite.example.cfd.CfdTradingEngine.RiskControlSettings;

/**
 * CFD trading simulation with liquidation, fees and persistence adapter.
 */
public class CfdTradingEngineExample {
    /**
     * Runs the CFD trading simulation.
     *
     * @param args Command line args.
     */
    public static void main(String[] args) {
        InMemoryTradingStateRepository repository = new InMemoryTradingStateRepository();
        CfdTradingEngine engine = new CfdTradingEngine(
                new RateBasedTradingCostModel(
                        new BigDecimal("0.0005"),
                        new BigDecimal("0.0005"),
                        new BigDecimal("0.0001"),
                        new BigDecimal("50")
                ),
                new RiskControlSettings(new BigDecimal("0.40")),
                repository
        );

        engine.createUser("user-1", new BigDecimal("10000"));

        String btcPosition = engine.openPosition(new OpenPositionRequest(
                "user-1",
                "BTCUSD",
                PositionSide.LONG,
                new BigDecimal("0.5"),
                new BigDecimal("60000"),
                new BigDecimal("0.10")
        ));

        System.out.println("After open: " + engine.accountOf("user-1"));

        WebSocketQuoteSubscriber quoteSubscriber = new WebSocketQuoteSubscriber(engine);
        QuoteUpdateResult quoteResult = quoteSubscriber.onMessage("{\"symbol\":\"BTCUSD\",\"price\":62000}");
        System.out.println("After websocket quote: " + quoteResult.updatedAccounts().get("user-1"));

        Map<String, BigDecimal> overnightFees = engine.applyOvernightFinancing();
        System.out.println("Overnight funding charged: " + overnightFees);

        engine.closePosition(btcPosition, new BigDecimal("61500"));
        AccountSnapshot afterClose = engine.accountOf("user-1");
        System.out.println("After close: " + afterClose);
        System.out.println("Persisted positions count: " + repository.positionCount());
    }
}
