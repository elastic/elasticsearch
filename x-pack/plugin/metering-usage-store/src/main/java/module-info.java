/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

module org.elasticsearch.metering.usagestore {
    requires org.apache.lucene.core;
    requires org.elasticsearch.base;
    requires org.elasticsearch.logging;
    requires org.elasticsearch.server;
    requires org.elasticsearch.xcontent;

    // StoreUsageAction is the API of internal callers, such as ES|QL.
    // TODO use a qualified export once esql-usage-reporting is modular
    exports org.elasticsearch.xpack.metering.usagestore;
    // transport actions are instantiated by Guice
    exports org.elasticsearch.xpack.metering.usagestore.transport to org.elasticsearch.server;
}
