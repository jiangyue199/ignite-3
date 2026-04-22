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

import java.math.BigDecimal;
import org.apache.ignite.example.cfd.CfdTradingEngine.OpenPositionRequest;
import org.apache.ignite.example.cfd.CfdTradingEngine.PositionSide;
import org.apache.ignite.example.cfd.WebSocketQuoteSubscriber.QuoteMessage;
import org.junit.jupiter.api.Test;

/**
 * Tests websocket quote adapter.
 */
public class WebSocketQuoteSubscriberTest {
    @Test
    public void shouldParseAndApplyQuoteMessage() {
        CfdTradingEngine engine = new CfdTradingEngine();
        engine.createUser("ws-user", new BigDecimal("5000"));
        engine.openPosition(new OpenPositionRequest(
                "ws-user",
                "BTCUSD",
                PositionSide.LONG,
                new BigDecimal("1"),
                new BigDecimal("1000"),
                new BigDecimal("0.1")
        ));

        WebSocketQuoteSubscriber subscriber = new WebSocketQuoteSubscriber(engine);
        subscriber.onMessage("{\"symbol\":\"BTCUSD\",\"price\":1050}");

        assertEquals(0, engine.accountOf("ws-user").unrealizedPnl().compareTo(new BigDecimal("50")));
    }

    @Test
    public void shouldRejectInvalidPayload() {
        WebSocketQuoteSubscriber subscriber = new WebSocketQuoteSubscriber(new CfdTradingEngine());

        assertThrows(IllegalArgumentException.class, () -> subscriber.onMessage("not-json"));
        assertThrows(IllegalArgumentException.class, () -> subscriber.onMessage("{\"symbol\":\"\",\"price\":1}"));
        assertThrows(IllegalArgumentException.class, () -> subscriber.onMessage("{\"symbol\":\"BTCUSD\"}"));
    }

    @Test
    public void shouldExposeParsedQuoteDto() {
        WebSocketQuoteSubscriber subscriber = new WebSocketQuoteSubscriber(new CfdTradingEngine());

        QuoteMessage quote = subscriber.parseQuote("{\"symbol\":\"ETHUSD\",\"price\":\"3020.5\"}");
        assertEquals("ETHUSD", quote.symbol());
        assertEquals(0, quote.price().compareTo(new BigDecimal("3020.5")));
    }
}
