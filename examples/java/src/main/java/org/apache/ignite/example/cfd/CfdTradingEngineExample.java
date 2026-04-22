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

/**
 * Simple CFD in-memory trading simulation.
 */
public class CfdTradingEngineExample {
    /**
     * Runs the CFD trading simulation.
     *
     * @param args Command line args.
     */
    public static void main(String[] args) {
        CfdTradingEngine engine = new CfdTradingEngine();

        engine.createUser("user-1", new BigDecimal("10000"));

        String btcPositionId = engine.openPosition(new OpenPositionRequest(
                "user-1",
                "BTCUSD",
                PositionSide.LONG,
                new BigDecimal("0.5"),
                new BigDecimal("60000"),
                new BigDecimal("0.10")
        ));

        System.out.println("After open: " + engine.accountOf("user-1"));

        Map<String, AccountSnapshot> quoteUpdate = engine.onQuote("BTCUSD", new BigDecimal("62000"));
        System.out.println("After quote 62000: " + quoteUpdate.get("user-1"));

        engine.closePosition(btcPositionId, new BigDecimal("61500"));
        System.out.println("After close: " + engine.accountOf("user-1"));
    }
}
