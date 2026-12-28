/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.server.tablet.consumer.group;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.metadata.TableBucket;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Queue;
import java.util.Set;

/** Sticky, load-balanced bucket assignment for homogeneous and overlapping subscriptions. */
@Internal
public final class UniformServerBucketAssignor implements ServerBucketAssignor {

    /** {@inheritDoc} */
    @Override
    public String name() {
        return "uniform";
    }

    /** {@inheritDoc} */
    @Override
    public Map<String, Set<TableBucket>> assign(GroupSpec spec, ClusterTopologySnapshot topology) {
        Map<String, Set<TableBucket>> result = new LinkedHashMap<>();
        List<String> members = new ArrayList<>(spec.subscriptions().keySet());
        if (members.isEmpty()) {
            return result;
        }
        Collections.sort(members);
        Set<Long> first = spec.subscriptions().get(members.get(0));
        boolean homogeneous = true;
        Set<TableBucket> unowned = new LinkedHashSet<>();
        topology.bucketsByTable().values().forEach(unowned::addAll);
        for (String member : members) {
            Set<Long> tables = spec.subscriptions().get(member);
            homogeneous &= first.equals(tables);
            Set<TableBucket> retained = new LinkedHashSet<>();
            for (TableBucket bucket :
                    spec.previousAssignment().getOrDefault(member, Collections.emptySet())) {
                if (tables.contains(bucket.getTableId()) && unowned.remove(bucket)) {
                    retained.add(bucket);
                }
            }
            result.put(member, retained);
        }
        if (homogeneous) {
            unowned.removeIf(bucket -> !first.contains(bucket.getTableId()));
            distributeByQuota(members, result, unowned);
        } else {
            distributeBySubscription(spec, members, result, unowned);
        }
        return result;
    }

    private static void distributeByQuota(
            List<String> members, Map<String, Set<TableBucket>> result, Set<TableBucket> unowned) {
        int total = unowned.size() + result.values().stream().mapToInt(Set::size).sum();
        int base = total / members.size();
        int extra = total % members.size();
        // Give the larger quotas to members that can fill them without a transfer.
        members.sort(Comparator.comparingInt((String id) -> result.get(id).size()).reversed());
        Queue<Integer> underQuota = new ArrayDeque<>();
        for (int i = 0; i < members.size(); i++) {
            Set<TableBucket> retained = result.get(members.get(i));
            int quota = base + (i < extra ? 1 : 0);
            Iterator<TableBucket> iterator = retained.iterator();
            while (retained.size() > quota) {
                unowned.add(iterator.next());
                iterator.remove();
            }
            if (retained.size() < quota) {
                underQuota.add(i);
            }
        }
        // Free buckets are grouped by table. Rotate only members that still have capacity.
        for (TableBucket bucket : unowned) {
            Integer i = underQuota.remove();
            Set<TableBucket> assigned = result.get(members.get(i));
            assigned.add(bucket);
            if (assigned.size() < base + (i < extra ? 1 : 0)) {
                underQuota.add(i);
            }
        }
    }

    private static void distributeBySubscription(
            GroupSpec spec,
            List<String> members,
            Map<String, Set<TableBucket>> result,
            Set<TableBucket> unowned) {
        Map<Long, List<String>> subscribers = new HashMap<>();
        for (String member : members) {
            for (long table : spec.subscriptions().get(member)) {
                subscribers.computeIfAbsent(table, ignored -> new ArrayList<>()).add(member);
            }
        }
        Comparator<String> byLoad =
                Comparator.comparingInt((String member) -> result.get(member).size())
                        .thenComparing(Comparator.naturalOrder());
        Map<Long, List<TableBucket>> free = new LinkedHashMap<>();
        for (TableBucket bucket : unowned) {
            free.computeIfAbsent(bucket.getTableId(), ignored -> new ArrayList<>()).add(bucket);
        }
        free.forEach(
                (table, buckets) -> {
                    if (subscribers.containsKey(table)) {
                        PriorityQueue<String> eligible = new PriorityQueue<>(byLoad);
                        eligible.addAll(subscribers.get(table));
                        for (TableBucket bucket : buckets) {
                            String member = eligible.remove();
                            result.get(member).add(bucket);
                            eligible.add(member);
                        }
                    }
                });

        // Each path reduces the sum of squared loads. Intermediates exchange one bucket
        // each, so a member with a disjoint subscription can still relieve a heavy donor.
        boolean moved;
        do {
            members.sort(byLoad.reversed());
            int minimum = result.get(members.get(members.size() - 1)).size();
            moved = false;
            for (String donor : members) {
                if (result.get(donor).size() <= minimum + 1) {
                    break;
                }
                if (transfer(donor, result, subscribers, spec.previousAssignment())) {
                    moved = true;
                    break;
                }
            }
        } while (moved);
    }

    private static boolean transfer(
            String donor,
            Map<String, Set<TableBucket>> result,
            Map<Long, List<String>> subscribers,
            Map<String, Set<TableBucket>> previous) {
        Queue<String> queue = new ArrayDeque<>();
        queue.add(donor);
        Map<String, String> parent = new HashMap<>();
        parent.put(donor, donor);
        Map<String, TableBucket> incoming = new HashMap<>();
        Set<Long> visitedTables = new HashSet<>();
        while (!queue.isEmpty()) {
            String from = queue.remove();
            Set<TableBucket> sticky = previous.getOrDefault(from, Collections.emptySet());
            for (boolean moveSticky : new boolean[] {false, true}) {
                for (TableBucket bucket : result.get(from)) {
                    if (sticky.contains(bucket) != moveSticky
                            || !visitedTables.add(bucket.getTableId())) {
                        continue;
                    }
                    for (String to : subscribers.get(bucket.getTableId())) {
                        if (parent.putIfAbsent(to, from) != null) {
                            continue;
                        }
                        incoming.put(to, bucket);
                        if (result.get(to).size() + 1 < result.get(donor).size()) {
                            String receiver = to;
                            while (!receiver.equals(donor)) {
                                TableBucket moved = incoming.get(receiver);
                                result.get(receiver).add(moved);
                                receiver = parent.get(receiver);
                                result.get(receiver).remove(moved);
                            }
                            return true;
                        }
                        queue.add(to);
                    }
                }
            }
        }
        return false;
    }
}
