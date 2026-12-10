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

package org.apache.fluss.rpc.netty.server;

import org.apache.fluss.metrics.Counter;
import org.apache.fluss.metrics.DescriptiveStatisticsHistogram;
import org.apache.fluss.metrics.Gauge;
import org.apache.fluss.metrics.Histogram;
import org.apache.fluss.metrics.MeterView;
import org.apache.fluss.metrics.MetricNames;
import org.apache.fluss.metrics.ThreadSafeSimpleCounter;
import org.apache.fluss.metrics.groups.MetricGroup;
import org.apache.fluss.rpc.messages.ApiMessage;
import org.apache.fluss.rpc.messages.FetchLogRequest;
import org.apache.fluss.rpc.messages.ListOffsetsRequest;
import org.apache.fluss.rpc.messages.LookupRequest;
import org.apache.fluss.rpc.messages.PutKvRequest;
import org.apache.fluss.rpc.protocol.ApiKeys;
import org.apache.fluss.rpc.protocol.Errors;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

import static org.apache.fluss.rpc.util.CommonRpcMessageUtils.hasHistoricalLookup;
import static org.apache.fluss.rpc.util.CommonRpcMessageUtils.hasHistoricalPut;

/**
 * A class wrapping the metrics registered for different request types. It's mainly used to simplify
 * the metric update for a specified request type.
 */
public class RequestsMetrics {

    /** Request name used for Kafka Produce metrics. */
    public static final String KAFKA_PRODUCE_REQUEST_NAME = "kafka_produce";

    /** Request name used for Kafka Metadata metrics. */
    public static final String KAFKA_METADATA_REQUEST_NAME = "kafka_metadata";

    private static final List<String> KAFKA_REQUEST_NAMES =
            Arrays.asList(KAFKA_PRODUCE_REQUEST_NAME, KAFKA_METADATA_REQUEST_NAME);

    // a map from request name to the metrics registered for the request name
    private final Map<String, Metrics> metricsByRequest = new HashMap<>();

    private final MetricGroup serverMetricsGroup;
    private final MetricGroup requestMetricGroup;

    private RequestsMetrics(MetricGroup serverMetricsGroup, Collection<String> requestNames) {
        this.serverMetricsGroup = serverMetricsGroup;
        // Register named requests first so "request" is created as a key for reporter labels.
        registerRequests(requestNames);
        this.requestMetricGroup = serverMetricsGroup.addGroup("request");
    }

    /**
     * Creates metrics for native TabletServer requests, including follower and historical variants.
     */
    public static RequestsMetrics createTabletServerRequestMetrics(MetricGroup serverMetricsGroup) {
        List<String> requestNames = new ArrayList<>();
        for (ApiKeys apiKey :
                Arrays.asList(
                        ApiKeys.PRODUCE_LOG,
                        ApiKeys.PUT_KV,
                        ApiKeys.LOOKUP,
                        ApiKeys.FETCH_LOG,
                        ApiKeys.PREFIX_LOOKUP,
                        ApiKeys.GET_METADATA,
                        ApiKeys.LIST_OFFSETS,
                        ApiKeys.LIMIT_SCAN,
                        ApiKeys.SCAN_KV,
                        ApiKeys.GET_TABLE_STATS,
                        ApiKeys.NOTIFY_LEADER_AND_ISR,
                        ApiKeys.STOP_REPLICA)) {
            requestNames.add(toRequestName(apiKey, false, false));
        }
        requestNames.add(toRequestName(ApiKeys.FETCH_LOG, true, false));
        requestNames.add(toRequestName(ApiKeys.LIST_OFFSETS, true, false));
        requestNames.add(toRequestName(ApiKeys.LOOKUP, false, true));
        requestNames.add(toRequestName(ApiKeys.PUT_KV, false, true));
        return new RequestsMetrics(serverMetricsGroup, requestNames);
    }

    /** Creates the CoordinatorServer request group for queue gauges. */
    public static RequestsMetrics createCoordinatorServerRequestMetrics(
            MetricGroup serverMetricsGroup) {
        return new RequestsMetrics(serverMetricsGroup, Collections.emptyList());
    }

    /** Registers Kafka requests before the server starts accepting connections. */
    void registerKafkaRequestMetrics() {
        registerRequests(KAFKA_REQUEST_NAMES);
    }

    private void registerRequests(Collection<String> requestNames) {
        for (String requestName : requestNames) {
            metricsByRequest.computeIfAbsent(
                    requestName, name -> new Metrics(serverMetricsGroup.addGroup("request", name)));
        }
    }

    /** The metric group of the server, which holds the request metric group. */
    MetricGroup serverMetricGroup() {
        return serverMetricsGroup;
    }

    /** Create a gauge metric in the request metric group. */
    <T, G extends Gauge<T>> void gauge(String name, G gauge) {
        requestMetricGroup.gauge(name, gauge);
    }

    /** Create a gauge metric in a child group of the request metric group. */
    <T, G extends Gauge<T>> void gauge(String groupKey, String groupValue, String name, G gauge) {
        requestMetricGroup.addGroup(groupKey, groupValue).gauge(name, gauge);
    }

    private static String toRequestName(
            ApiKeys apiKeys, boolean isFromFollower, boolean isHistorical) {
        switch (apiKeys) {
            case PRODUCE_LOG:
                return "produceLog";
            case PUT_KV:
                return isHistorical ? "historicalPutKv" : "putKv";
            case LOOKUP:
                return isHistorical ? "historicalLookup" : "lookup";
            case PREFIX_LOOKUP:
                return "prefixLookup";
            case FETCH_LOG:
                return isFromFollower ? "fetchLogFollower" : "fetchLogClient";
            case LIST_OFFSETS:
                return isFromFollower ? "listOffsetsFollower" : "listOffsetsClient";
            case LIMIT_SCAN:
                return "limitScan";
            case SCAN_KV:
                return "scanKv";
            case GET_TABLE_STATS:
                return "tableStats";
            case NOTIFY_LEADER_AND_ISR:
                return "notifyLeaderAndIsr";
            case STOP_REPLICA:
                return "stopReplica";
            case GET_METADATA:
                return "metadata";
            default:
                return "unknown";
        }
    }

    public Optional<Metrics> getMetrics(
            short apiKey, boolean isFromFollower, boolean isHistorical) {
        String requestName = toRequestName(ApiKeys.forId(apiKey), isFromFollower, isHistorical);
        return getMetrics(requestName);
    }

    /** Returns the metrics registered for the request name. */
    public Optional<Metrics> getMetrics(String requestName) {
        return Optional.ofNullable(metricsByRequest.get(requestName));
    }

    /** Returns the metrics registered for the type of the given Fluss request. */
    Optional<Metrics> getMetrics(FlussRequest request) {
        boolean isFromFollower = false;
        boolean isHistorical = false;
        ApiMessage requestMessage = request.getMessage();
        if (request.getApiKey() == ApiKeys.FETCH_LOG.id) {
            isFromFollower = ((FetchLogRequest) requestMessage).getFollowerServerId() >= 0;
        } else if (request.getApiKey() == ApiKeys.LIST_OFFSETS.id) {
            isFromFollower = ((ListOffsetsRequest) requestMessage).getFollowerServerId() >= 0;
        } else if (request.getApiKey() == ApiKeys.LOOKUP.id) {
            isHistorical = hasHistoricalLookup((LookupRequest) requestMessage);
        } else if (request.getApiKey() == ApiKeys.PUT_KV.id) {
            isHistorical = hasHistoricalPut((PutKvRequest) requestMessage);
        }
        String requestName =
                toRequestName(ApiKeys.forId(request.getApiKey()), isFromFollower, isHistorical);
        return getMetrics(requestName);
    }

    /** A class wrapping all registered metrics for a given request type. */
    public static final class Metrics {
        private static final int WINDOW_SIZE = 1024;
        private final MetricGroup metricGroup;
        private final Counter requestsCount;
        private final Counter errorsCount;
        private final Map<Errors, Counter> errorsCountByError = new ConcurrentHashMap<>();

        private final Histogram requestBytes;

        private final Histogram requestQueueTimeMs;
        private final Histogram requestProcessTimeMs;
        private final Histogram requestSyncProcessTimeUs;
        private final Counter requestSyncProcessTimeUsSum;
        private final Histogram responseSendTimeMs;
        private final Histogram totalTimeMs;

        private Metrics(MetricGroup metricGroup) {
            this.metricGroup = metricGroup;
            requestsCount = new ThreadSafeSimpleCounter();
            metricGroup.meter(MetricNames.REQUESTS_RATE, new MeterView(requestsCount));
            errorsCount = new ThreadSafeSimpleCounter();
            metricGroup.meter(MetricNames.ERRORS_RATE, new MeterView(errorsCount));

            requestBytes =
                    metricGroup.histogram(
                            MetricNames.REQUEST_BYTES,
                            new DescriptiveStatisticsHistogram(
                                    WINDOW_SIZE, DescriptiveStatisticsHistogram.DEFAULT_MAX_AGE));
            requestQueueTimeMs =
                    metricGroup.histogram(
                            MetricNames.REQUEST_QUEUE_TIME_MS,
                            new DescriptiveStatisticsHistogram(
                                    WINDOW_SIZE, DescriptiveStatisticsHistogram.DEFAULT_MAX_AGE));
            requestProcessTimeMs =
                    metricGroup.histogram(
                            MetricNames.REQUEST_PROCESS_TIME_MS,
                            new DescriptiveStatisticsHistogram(
                                    WINDOW_SIZE, DescriptiveStatisticsHistogram.DEFAULT_MAX_AGE));
            requestSyncProcessTimeUs =
                    metricGroup.histogram(
                            MetricNames.REQUEST_SYNC_PROCESS_TIME_US,
                            new DescriptiveStatisticsHistogram(
                                    WINDOW_SIZE, DescriptiveStatisticsHistogram.DEFAULT_MAX_AGE));
            requestSyncProcessTimeUsSum =
                    metricGroup.counter(
                            MetricNames.REQUEST_SYNC_PROCESS_TIME_US_SUM,
                            new ThreadSafeSimpleCounter());
            responseSendTimeMs =
                    metricGroup.histogram(
                            MetricNames.RESPONSE_SEND_TIME_MS,
                            new DescriptiveStatisticsHistogram(
                                    WINDOW_SIZE, DescriptiveStatisticsHistogram.DEFAULT_MAX_AGE));
            totalTimeMs =
                    metricGroup.histogram(
                            MetricNames.REQUEST_TOTAL_TIME_MS,
                            new DescriptiveStatisticsHistogram(
                                    WINDOW_SIZE, DescriptiveStatisticsHistogram.DEFAULT_MAX_AGE));
        }

        public Counter getRequestsCount() {
            return requestsCount;
        }

        public Counter getErrorsCount() {
            return errorsCount;
        }

        /** Records a processed request when its response is submitted to Netty. */
        public void recordRequest(
                int bytes,
                long startTimeMs,
                long requestDequeTimeMs,
                long requestCompletedTimeMs,
                long requestEndTimeMs) {
            requestsCount.inc();
            requestBytes.update(bytes);
            requestQueueTimeMs.update(requestDequeTimeMs - startTimeMs);
            requestProcessTimeMs.update(requestCompletedTimeMs - requestDequeTimeMs);
            responseSendTimeMs.update(requestEndTimeMs - requestCompletedTimeMs);
            totalTimeMs.update(requestEndTimeMs - startTimeMs);
        }

        void markError(Errors error) {
            errorsCount.inc();
            markErrorCount(error, 1);
        }

        void markErrorCount(Errors error, int count) {
            errorsCountByError.computeIfAbsent(error, this::registerErrorMeter).inc(count);
        }

        private Counter registerErrorMeter(Errors error) {
            Counter perErrorCount = new ThreadSafeSimpleCounter();
            metricGroup
                    .addGroup("error", error.name())
                    .meter(MetricNames.ERRORS_RATE, new MeterView(perErrorCount));
            return perErrorCount;
        }

        public Histogram getRequestBytes() {
            return requestBytes;
        }

        public Histogram getRequestQueueTimeMs() {
            return requestQueueTimeMs;
        }

        public Histogram getRequestProcessTimeMs() {
            return requestProcessTimeMs;
        }

        void recordSyncProcessTimeUs(long durationUs) {
            requestSyncProcessTimeUs.update(durationUs);
            requestSyncProcessTimeUsSum.inc(durationUs);
        }

        public Histogram getResponseSendTimeMs() {
            return responseSendTimeMs;
        }

        public Histogram getTotalTimeMs() {
            return totalTimeMs;
        }
    }
}
