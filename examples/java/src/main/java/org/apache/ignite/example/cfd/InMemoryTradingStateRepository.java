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

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import org.apache.ignite.example.cfd.CfdTradingEngine.AccountSnapshot;
import org.apache.ignite.example.cfd.CfdTradingEngine.PositionSnapshot;
import org.apache.ignite.example.cfd.CfdTradingEngine.TradingStateRepository;

/**
 * In-memory implementation of {@link TradingStateRepository}.
 */
public class InMemoryTradingStateRepository implements TradingStateRepository {
    private final ConcurrentMap<String, AccountSnapshot> accountSnapshots = new ConcurrentHashMap<>();

    private final ConcurrentMap<String, PositionSnapshot> positionSnapshots = new ConcurrentHashMap<>();

    @Override
    public void saveAccount(AccountSnapshot accountSnapshot) {
        accountSnapshots.put(accountSnapshot.userId(), accountSnapshot);
    }

    @Override
    public void savePosition(PositionSnapshot positionSnapshot) {
        positionSnapshots.put(positionSnapshot.positionId(), positionSnapshot);
    }

    @Override
    public void deletePosition(String positionId) {
        positionSnapshots.remove(positionId);
    }

    /**
     * Returns a snapshot by user id.
     */
    public AccountSnapshot accountSnapshot(String userId) {
        return accountSnapshots.get(userId);
    }

    /**
     * Returns stored positions sorted by open sequence.
     */
    public List<PositionSnapshot> positionSnapshots() {
        List<PositionSnapshot> snapshots = new ArrayList<>(positionSnapshots.values());
        snapshots.sort(Comparator.comparingLong(PositionSnapshot::openedSequence));
        return snapshots;
    }

    /**
     * Returns account store size.
     */
    public int accountCount() {
        return accountSnapshots.size();
    }

    /**
     * Returns position store size.
     */
    public int positionCount() {
        return positionSnapshots.size();
    }

    /**
     * Returns immutable view of account cache for diagnostics.
     */
    public Map<String, AccountSnapshot> accountView() {
        return Map.copyOf(accountSnapshots);
    }
}
