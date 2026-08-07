/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.cdc.common.inference;

/**
 * Schema-inference strategy VVR passes when it creates a custom format deserializer.
 *
 * <p>VVR selects a value during source initialization and passes it to the factory. The enum has
 * no mutable state and is safely serializable. Custom format authors cannot extend this type; they
 * configure their schema lifecycle from the received value.
 */
public enum SchemaInferenceStrategy {
    /**
     * Directs VVR to infer and update schema continuously while the source runs.
     *
     * <p>VVR passes this stateless value before deserializer creation. Users cannot override or add
     * enum values; their implementations should support recoverable continuous schema updates.
     */
    CONTINUOUS("continuous"),

    /**
     * Directs VVR to determine schema statically before data processing.
     *
     * <p>VVR passes this stateless value before deserializer creation. Users cannot override or add
     * enum values; their implementations should use the determined, recoverable schema.
     */
    STATIC("static");

    /** Stable lowercase value used by VVR configuration and diagnostics. */
    private final String value;

    /**
     * Constructs one fixed VVR schema-inference strategy constant.
     *
     * <p>The JVM calls this only during class initialization; neither VVR nor custom format authors
     * call it directly. The argument is a non-null stable text value; state is immutable and safely
     * serializable after construction, and the constructor has no result or checked exception.
     *
     * @param value non-null stable value used for VVR's external string form
     */
    SchemaInferenceStrategy(String value) {
        this.value = value;
    }

    /**
     * Returns the stable lowercase strategy name used by VVR configuration, logging, and factories.
     *
     * <p>VVR may call this during initialization and diagnostics. It changes no state, never
     * returns {@code null}, and has no checked exception. Users cannot override enum values; they
     * should consume this string instead of assuming the form of {@link #name()}.
     *
     * @return non-null stable text: {@code continuous} or {@code static}
     */
    @Override
    public String toString() {
        return value;
    }
}
