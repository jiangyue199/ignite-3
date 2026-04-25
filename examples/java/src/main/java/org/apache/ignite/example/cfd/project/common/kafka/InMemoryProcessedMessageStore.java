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

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * In-memory store for consumed message ids.
 */
public class InMemoryProcessedMessageStore implements ProcessedMessageStore {
    private final ConcurrentMap<String, Set<String>> processedByGroup = new ConcurrentHashMap<>();

    @Override
    public boolean isProcessed(String consumerGroup, String messageId) {
        Set<String> processedIds = processedByGroup.get(consumerGroup);
        return processedIds != null && processedIds.contains(messageId);
    }

    @Override
    public void markProcessed(String consumerGroup, String messageId) {
        processedByGroup.computeIfAbsent(consumerGroup, key -> ConcurrentHashMap.newKeySet())
                .add(messageId);
    }

    @Override
    public boolean tryMarkProcessed(String consumerGroup, String messageId) {
        return processedByGroup.computeIfAbsent(consumerGroup, key -> ConcurrentHashMap.newKeySet())
                .add(messageId);
    }

}
