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

/** Lossless value hierarchy matching the HawDB C ABI JSON encoding. */
sealed interface Value {
    data object Null : Value

    data class Bool(val value: Boolean) : Value

    data class Int64(val value: Long) : Value

    data class Float64(val value: Double) : Value

    data class Text(val value: String) : Value

    class Bytes(value: ByteArray) : Value {
        private val data: ByteArray = value.copyOf()

        val bytes: ByteArray
            get() = data.copyOf()

        override fun equals(other: Any?): Boolean =
            this === other || (other is Bytes && data.contentEquals(other.data))

        override fun hashCode(): Int = data.contentHashCode()

        override fun toString(): String = "Bytes(size=${data.size})"
    }

    data class ListValue(val items: List<Value>) : Value

    data class MapValue(val entries: Map<String, Value>) : Value

    data class Decimal(val value: String) : Value

    data class Uuid(val value: String) : Value

    data class Date(val value: String) : Value

    data class LocalTime(val value: String) : Value

    data class LocalDateTime(val value: String) : Value

    data class DateTime(val value: String) : Value

    data class Duration(val value: String) : Value

    /**
     * Dense embedding vector. HawDB stores vector coordinates as 32-bit floats (`f32`), so values
     * without an exact single-precision representation round to `f32` on round-trip.
     */
    data class Vector(val values: List<Double>) : Value
}

/** Write operations executed by one Cypher statement (all zero for reads and SQL). */
data class QueryCounters(
    val nodesCreated: ULong = 0u,
    val nodesDeleted: ULong = 0u,
    val relationshipsCreated: ULong = 0u,
    val relationshipsDeleted: ULong = 0u,
    val propertiesSet: ULong = 0u,
    val labelsAdded: ULong = 0u,
    val labelsRemoved: ULong = 0u,
    val indexesAdded: ULong = 0u,
    val indexesRemoved: ULong = 0u,
    val constraintsAdded: ULong = 0u,
    val constraintsRemoved: ULong = 0u,
) {
    fun containsUpdates(): Boolean =
        nodesCreated != 0uL ||
            nodesDeleted != 0uL ||
            relationshipsCreated != 0uL ||
            relationshipsDeleted != 0uL ||
            propertiesSet != 0uL ||
            labelsAdded != 0uL ||
            labelsRemoved != 0uL ||
            indexesAdded != 0uL ||
            indexesRemoved != 0uL ||
            constraintsAdded != 0uL ||
            constraintsRemoved != 0uL
}

/** Materialized statement result preserving duplicate column names and row multiplicity. */
data class QueryResult(
    val columns: List<String>,
    val rows: List<List<Value>>,
    val counters: QueryCounters = QueryCounters(),
) {
    fun dicts(): List<Map<String, Value>> = rows.map { row ->
        buildMap(columns.size) {
            columns.forEachIndexed { index, name ->
                put(name, if (index < row.size) row[index] else Value.Null)
            }
        }
    }
}

/** Report returned by [Database.backup] and [Database.restore]. */
data class BackupReport(
    val generation: ULong,
    val checkpointCommitEpoch: ULong,
    val fileCount: ULong,
    val totalBytes: ULong,
    val manifestChecksum: ULong,
)

/** Report returned by [Database.scrub]. */
data class ScrubReport(
    val generation: ULong,
    val checkedFileCount: ULong,
    val checkedBytes: ULong,
    val sha256VerifiedFileCount: ULong,
    val walRecordCount: ULong,
    val walBytes: ULong,
)

/** Report returned by [Database.exportDump]. */
data class ExportReport(
    val dumpFormatVersion: Int,
    val persistentFormatVersion: Int,
    val hawdbVersion: String,
    val branch: String?,
    val commitEpoch: ULong,
    val tableCount: ULong,
    val tableRowCount: ULong,
    val nodeCount: ULong,
    val relationshipCount: ULong,
    val fileCount: ULong,
    val totalBytes: ULong,
    val manifestSha256: String,
)

/** Report returned by [Database.importDump]. */
data class ImportReport(
    val dumpFormatVersion: Int,
    val sourceHawdbVersion: String,
    val sourcePersistentFormatVersion: Int,
    val persistentFormatVersion: Int,
    val tableCount: ULong,
    val tableRowCount: ULong,
    val nodeCount: ULong,
    val relationshipCount: ULong,
    val fileCount: ULong,
    val totalBytes: ULong,
    val manifestSha256: String,
)

/** Report returned by [Database.verifyDump]. */
data class VerifyDumpReport(
    val dumpFormatVersion: Int,
    val sourceHawdbVersion: String,
    val sourcePersistentFormatVersion: Int,
    val branch: String?,
    val commitEpoch: ULong,
    val tableCount: ULong,
    val tableRowCount: ULong,
    val nodeCount: ULong,
    val relationshipCount: ULong,
    val fileCount: ULong,
    val totalBytes: ULong,
    val manifestSha256: String,
)
