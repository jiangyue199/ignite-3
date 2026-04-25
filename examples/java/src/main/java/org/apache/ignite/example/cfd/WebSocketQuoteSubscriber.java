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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.math.BigDecimal;
import java.util.Objects;

/**
 * Adapter that maps websocket text messages into {@link CfdTradingEngine#onQuoteWithEvents(String, BigDecimal)} calls.
 */
public class WebSocketQuoteSubscriber {
    private final CfdTradingEngine engine;

    private final ObjectMapper objectMapper;

    /**
     * Creates subscriber with default Jackson mapper.
     */
    public WebSocketQuoteSubscriber(CfdTradingEngine engine) {
        this(engine, new ObjectMapper());
    }

    /**
     * Creates subscriber.
     */
    public WebSocketQuoteSubscriber(CfdTradingEngine engine, ObjectMapper objectMapper) {
        this.engine = Objects.requireNonNull(engine, "engine");
        this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper");
    }

    /**
     * Handles one websocket text frame in JSON format: {"symbol":"BTCUSD","price":62000}.
     *
     * @param textMessage Websocket payload.
     * @return Quote update result from engine.
     */
    public CfdTradingEngine.QuoteUpdateResult onMessage(String textMessage) {
        QuoteMessage quoteMessage = parseQuote(textMessage);
        return engine.onQuoteWithEvents(quoteMessage.symbol(), quoteMessage.price());
    }

    /**
     * Parses quote message.
     */
    public QuoteMessage parseQuote(String textMessage) {
        if (textMessage == null || textMessage.isBlank()) {
            throw new IllegalArgumentException("textMessage must not be blank");
        }

        try {
            JsonNode root = objectMapper.readTree(textMessage);
            JsonNode symbolNode = root.get("symbol");
            JsonNode priceNode = root.get("price");
            if (symbolNode == null || symbolNode.asText().isBlank()) {
                throw new IllegalArgumentException("symbol must be provided");
            }
            if (priceNode == null) {
                throw new IllegalArgumentException("price must be provided");
            }

            return new QuoteMessage(symbolNode.asText(), new BigDecimal(priceNode.asText()));
        } catch (IOException e) {
            throw new IllegalArgumentException("Invalid websocket quote payload", e);
        }
    }

    /**
     * Parsed quote DTO.
     */
    public static final class QuoteMessage {
        private final String symbol;
        private final BigDecimal price;

        private QuoteMessage(String symbol, BigDecimal price) {
            this.symbol = symbol;
            this.price = price;
        }

        public String symbol() {
            return symbol;
        }

        public BigDecimal price() {
            return price;
        }
    }
}
