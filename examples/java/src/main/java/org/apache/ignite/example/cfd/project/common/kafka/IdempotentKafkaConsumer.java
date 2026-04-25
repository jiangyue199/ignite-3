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

package org.apache.ignite.example.cfd.project.common.kafka;

import java.util.Objects;
import java.util.function.Consumer;

/**
 * Consumer wrapper that provides idempotent message handling.
 */
public class IdempotentKafkaConsumer implements CfdKafkaConsumer {
    private final CfdKafkaConsumer delegate;

    private final ProcessedMessageStore processedMessageStore;

    /**
     * Creates idempotent consumer.
     */
    public IdempotentKafkaConsumer(
            CfdKafkaConsumer delegate,
            ProcessedMessageStore processedMessageStore
    ) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
        this.processedMessageStore = Objects.requireNonNull(processedMessageStore, "processedMessageStore");
    }

    @Override
    public void subscribe(String topic, Consumer<CfdKafkaMessage<?>> handler) {
        delegate.subscribe(topic, message -> {
            if (!processedMessageStore.tryMarkProcessed(group(), message.messageId())) {
                return;
            }

            handler.accept(message);
        });
    }

    @Override
    public String group() {
        return delegate.group();
    }
}
