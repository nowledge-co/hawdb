/*
 * Copyright 2026 Nowledge
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package ai.hawdb

/** Embedded resource profile passed to `hawdb_open`. */
enum class DeploymentProfile(val wireName: String) {
    SHARED_HOST("shared_host"),
    MOBILE_EMBEDDED("mobile_embedded"),
}

/** Commit synchronization policy passed to `hawdb_open`. */
enum class Durability(val wireName: String) {
    /** Synchronize every committed transaction before acknowledging it. */
    SYNC_ON_EVERY_WRITE("sync_on_every_write"),

    /**
     * Flush WAL bytes to the OS before acknowledging and synchronize at checkpoint
     * boundaries. A power failure may lose recently acknowledged transactions.
     */
    SYNC_ON_CHECKPOINT("sync_on_checkpoint"),
}

/** Volume free-space admission thresholds (`0 < stop < warning < recovery <= 100`). */
data class DiskCapacityPolicy(
    val stopPercent: Int,
    val warningPercent: Int,
    val recoveryPercent: Int,
    val maxBytes: ULong? = null,
)

/**
 * Options for [Database.open], [Database.openInDirectory], and [Database.openAndroid].
 *
 * Null properties omit the key so the native library applies its defaults.
 */
data class OpenOptions(
    val deploymentProfile: DeploymentProfile? = null,
    val namespaceDurabilityAnchor: String? = null,
    val readOnly: Boolean? = null,
    val durability: Durability? = null,
    val maxReadResultRows: ULong? = null,
    val maxReadIntermediateRows: ULong? = null,
    val maxReadResultPayloadBytes: ULong? = null,
    val relationalMonotonicAppendFastPath: Boolean? = null,
    val releaseMappedPagesAfterSearch: Boolean? = null,
    val diskCapacityPolicy: DiskCapacityPolicy? = null,
)
