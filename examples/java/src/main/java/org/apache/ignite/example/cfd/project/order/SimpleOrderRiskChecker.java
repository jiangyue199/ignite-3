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

package org.apache.ignite.example.cfd.project.order;

import org.apache.ignite.example.cfd.project.domain.OpenOrderRequest;

/**
 * Basic risk checker.
 */
public class SimpleOrderRiskChecker implements OrderRiskChecker {
    @Override
    public boolean allow(OpenOrderRequest request) {
        if (request == null) {
            return false;
        }
        if (request.userId() == null || request.userId().isBlank()) {
            return false;
        }
        if (request.symbol() == null || request.symbol().isBlank()) {
            return false;
        }
        if (request.quantity().signum() <= 0) {
            return false;
        }
        if (request.price().signum() <= 0) {
            return false;
        }
        if (request.marginRate().signum() <= 0) {
            return false;
        }

        return true;
    }
}
