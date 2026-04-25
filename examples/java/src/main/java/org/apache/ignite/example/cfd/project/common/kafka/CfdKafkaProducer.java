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

/**
 * Reliable producer abstraction with idempotent send semantics.
 */
public interface CfdKafkaProducer {
    /**
     * Sends message to topic specified in message envelope.
     */
    void send(CfdKafkaMessage<?> message);

    /**
     * Sends message reliably with retries and producer-side deduplication.
     *
     * @param message Message that already contains destination topic.
     */
    default void sendReliable(CfdKafkaMessage<?> message) {
        send(message);
    }
}
