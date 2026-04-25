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

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.net.http.WebSocket.Listener;
import java.util.Objects;
import java.util.concurrent.CompletionStage;
import java.util.function.Consumer;
import org.apache.ignite.example.cfd.CfdTradingEngine.QuoteUpdateResult;

/**
 * Websocket client that subscribes to quote stream and routes incoming quotes to {@link CfdTradingEngine}.
 */
public class RealtimeQuoteWebSocketClient implements AutoCloseable {
    private final HttpClient httpClient;

    private final URI endpoint;

    private final WebSocketQuoteSubscriber quoteSubscriber;

    private final Consumer<QuoteUpdateResult> onQuoteApplied;

    private volatile WebSocket webSocket;

    /**
     * Creates a websocket quote client.
     */
    public RealtimeQuoteWebSocketClient(
            HttpClient httpClient,
            URI endpoint,
            WebSocketQuoteSubscriber quoteSubscriber,
            Consumer<QuoteUpdateResult> onQuoteApplied
    ) {
        this.httpClient = Objects.requireNonNull(httpClient, "httpClient");
        this.endpoint = Objects.requireNonNull(endpoint, "endpoint");
        this.quoteSubscriber = Objects.requireNonNull(quoteSubscriber, "quoteSubscriber");
        this.onQuoteApplied = Objects.requireNonNull(onQuoteApplied, "onQuoteApplied");
    }

    /**
     * Opens websocket connection and starts consuming quote messages.
     */
    public synchronized void connect() {
        if (webSocket != null) {
            throw new IllegalStateException("WebSocket is already connected");
        }

        webSocket = httpClient.newWebSocketBuilder()
                .buildAsync(endpoint, new QuoteMessageListener())
                .join();
    }

    /**
     * Closes websocket session if opened.
     */
    @Override
    public synchronized void close() {
        WebSocket ws = webSocket;
        webSocket = null;
        if (ws != null) {
            ws.sendClose(WebSocket.NORMAL_CLOSURE, "shutdown").join();
        }
    }

    /**
     * Listener implementation for quote messages.
     */
    private class QuoteMessageListener implements Listener {
        @Override
        public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
            if (last) {
                QuoteUpdateResult result = quoteSubscriber.onMessage(data.toString());
                onQuoteApplied.accept(result);
            }

            webSocket.request(1);
            return null;
        }

        @Override
        public void onOpen(WebSocket webSocket) {
            webSocket.request(1);
        }
    }
}
