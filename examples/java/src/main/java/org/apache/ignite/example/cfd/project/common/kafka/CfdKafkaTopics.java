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
 * Topic names used in CFD modules.
 */
public final class CfdKafkaTopics {
    /** Order module emits open-order command for trade module. */
    public static final String ORDER_OPEN_REQUESTED = "cfd.order.open.requested";

    /** Trade module emits open result back to order module. */
    public static final String ORDER_OPEN_SUCCEEDED = "cfd.order.open.succeeded";

    /** Trade module emits open-position event for clearing module. */
    public static final String TRADE_OPENED = "cfd.trade.opened";

    private CfdKafkaTopics() {
        // No-op.
    }
}
