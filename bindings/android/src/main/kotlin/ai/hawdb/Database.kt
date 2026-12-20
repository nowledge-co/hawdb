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

import android.content.Context
import java.io.Closeable
import java.io.File
import java.util.UUID
import java.util.concurrent.locks.ReentrantLock
import kotlin.concurrent.withLock

internal object Native {
    init {
        System.loadLibrary("hawdb_android")
    }

    external fun version(): ByteArray

    external fun formatVersion(): Int

    external fun dumpFormatVersion(): Int

    external fun open(path: ByteArray, options: ByteArray): Long

    external fun openInMemory(): Long

    external fun close(handle: Long)

    external fun query(
        handle: Long,
        statement: ByteArray,
        params: ByteArray,
        isSql: Boolean,
        inTransaction: Boolean,
    ): ByteArray

    external fun beginTransaction(handle: Long)

    external fun commitTransaction(handle: Long): ByteArray

    external fun rollbackTransaction(handle: Long)

    external fun backup(handle: Long, dest: ByteArray): ByteArray

    external fun restore(src: ByteArray, dest: ByteArray): ByteArray

    external fun scrub(handle: Long): ByteArray

    external fun exportDump(handle: Long, dest: ByteArray): ByteArray

    external fun importDump(src: ByteArray, dest: ByteArray): ByteArray

    external fun verifyDump(path: ByteArray): ByteArray

    external fun confirmDumpPublication(path: ByteArray)
}

/** Active synchronous transaction scoped to a [Database.transaction] callback. */
class Transaction internal constructor(
    private val database: Database,
    private val token: UUID,
) {
    fun query(cypher: String, parameters: Map<String, Value> = emptyMap()): QueryResult =
        database.executeQuery(
            statement = cypher,
            encodedParams = JsonCodec.encodeCypherParams(parameters),
            isSql = false,
            transactionToken = token,
        )

    fun querySql(sql: String, parameters: List<Value> = emptyList()): QueryResult =
        database.executeQuery(
            statement = sql,
            encodedParams = JsonCodec.encodeSqlParams(parameters),
            isSql = true,
            transactionToken = token,
        )

    fun exec(cypher: String, parameters: Map<String, Value> = emptyMap()) {
        query(cypher, parameters)
    }
}

/**
 * Embedded HawDB database handle backed by the native C ABI via JNI.
 *
 * Calls and [close] are serialized per handle with a [ReentrantLock]. Handles do not install a
 * finalizer; always call [close] (or use [use]) to release native memory and exclusive file locks.
 */
class Database private constructor(
    private var handle: Long,
) : Closeable {
    private val lock = ReentrantLock()
    private var activeTransaction: UUID? = null

    fun query(cypher: String, parameters: Map<String, Value> = emptyMap()): QueryResult =
        executeQuery(
            statement = cypher,
            encodedParams = JsonCodec.encodeCypherParams(parameters),
            isSql = false,
            transactionToken = null,
        )

    fun querySql(sql: String, parameters: List<Value> = emptyList()): QueryResult =
        executeQuery(
            statement = sql,
            encodedParams = JsonCodec.encodeSqlParams(parameters),
            isSql = true,
            transactionToken = null,
        )

    fun exec(cypher: String, parameters: Map<String, Value> = emptyMap()) {
        query(cypher, parameters)
    }

    /**
     * Run [body] inside one atomic transaction. Commits on normal return and rolls back on throw.
     *
     * A failure during commit may leave the complete transaction committed; reconcile or retry
     * idempotently instead of treating the exception as proof of rollback.
     */
    fun <T> transaction(body: (Transaction) -> T): T = lock.withLock {
        val ptr = requireHandle()
        if (activeTransaction != null) throw transactionOpen()
        translateErrors { Native.beginTransaction(ptr) }
        val token = UUID.randomUUID()
        activeTransaction = token
        val value: T
        try {
            value = body(Transaction(this, token))
        } catch (original: Throwable) {
            try {
                translateErrors { Native.rollbackTransaction(ptr) }
            } catch (rollbackError: Throwable) {
                throw TransactionRollbackException(original, rollbackError)
            }
            throw original
        } finally {
            activeTransaction = null
        }
        // Native commit closes the transaction even when publication fails.
        translateErrors { Native.commitTransaction(ptr) }
        value
    }

    fun backup(destination: String): BackupReport = lock.withLock {
        if (activeTransaction != null) throw transactionOpen()
        val ptr = requireHandle()
        val report = translateErrors { Native.backup(ptr, JsonCodec.encodeUtf8(destination)) }
        JsonCodec.decodeBackupReport(report)
    }

    fun scrub(): ScrubReport = lock.withLock {
        if (activeTransaction != null) throw transactionOpen()
        val ptr = requireHandle()
        val report = translateErrors { Native.scrub(ptr) }
        JsonCodec.decodeScrubReport(report)
    }

    fun exportDump(destination: String): ExportReport = lock.withLock {
        if (activeTransaction != null) throw transactionOpen()
        val ptr = requireHandle()
        val report = translateErrors {
            Native.exportDump(ptr, JsonCodec.encodeUtf8(destination))
        }
        JsonCodec.decodeExportReport(report)
    }

    /** Idempotent close. Closing inside an active transaction callback throws `transaction_open`. */
    override fun close() {
        lock.withLock {
            if (activeTransaction != null) throw transactionOpen()
            if (handle != 0L) {
                val ptr = handle
                handle = 0L
                Native.close(ptr)
            }
        }
    }

    internal fun executeQuery(
        statement: String,
        encodedParams: ByteArray,
        isSql: Boolean,
        transactionToken: UUID?,
    ): QueryResult = lock.withLock {
        if (transactionToken != null) {
            if (activeTransaction != transactionToken) {
                throw HawDBException("no_transaction", "The transaction has finished")
            }
        } else if (activeTransaction != null) {
            throw transactionOpen()
        }
        val ptr = requireHandle()
        val response = translateErrors {
            Native.query(
                ptr,
                JsonCodec.encodeUtf8(statement),
                encodedParams,
                isSql,
                transactionToken != null,
            )
        }
        JsonCodec.decodeQueryResult(response)
    }

    private fun requireHandle(): Long {
        if (handle == 0L) throw HawDBException("closed", "The database is closed")
        return handle
    }

    companion object {
        fun version(): String = Native.version().toString(Charsets.UTF_8)

        fun formatVersion(): Int = Native.formatVersion()

        fun dumpFormatVersion(): Int = Native.dumpFormatVersion()

        fun inMemory(): Database {
            val ptr = translateErrors { Native.openInMemory() }
            return Database(ptr)
        }

        fun open(path: String, options: OpenOptions = OpenOptions()): Database {
            val encodedPath = JsonCodec.encodeUtf8(path)
            val encodedOptions = JsonCodec.encodeOpenOptions(options)
            val ptr = translateErrors {
                Native.open(encodedPath, encodedOptions)
            }
            return Database(ptr)
        }

        /**
         * Open a database directly beneath [baseDir], defaulting to [DeploymentProfile.MOBILE_EMBEDDED]
         * and anchoring namespace durability synchronization at [baseDir].
         */
        fun openInDirectory(
            baseDir: File,
            name: String = "hawdb",
            options: OpenOptions = OpenOptions(),
        ): Database {
            if (name.isEmpty() || name == "." || name == ".." ||
                name.contains('/') || name.contains('\\') || name.contains('\u0000')
            ) {
                throw HawDBException(
                    "invalid_argument",
                    "database name must be a single path component",
                )
            }
            val effectiveOptions = options.copy(
                deploymentProfile = options.deploymentProfile ?: DeploymentProfile.MOBILE_EMBEDDED,
                namespaceDurabilityAnchor = options.namespaceDurabilityAnchor ?: baseDir.path,
            )
            return open(File(baseDir, name).path, effectiveOptions)
        }

        /**
         * Open a database inside Android's `context.noBackupFilesDir`, anchored to that sandbox
         * directory with [DeploymentProfile.MOBILE_EMBEDDED] defaults.
         */
        fun openAndroid(
            context: Context,
            name: String = "hawdb",
            options: OpenOptions = OpenOptions(),
        ): Database = openInDirectory(context.noBackupFilesDir, name, options)

        fun restore(source: String, destination: String): BackupReport {
            val report = translateErrors {
                Native.restore(
                    JsonCodec.encodeUtf8(source),
                    JsonCodec.encodeUtf8(destination),
                )
            }
            return JsonCodec.decodeBackupReport(report)
        }

        fun importDump(source: String, destination: String): ImportReport {
            val report = translateErrors {
                Native.importDump(
                    JsonCodec.encodeUtf8(source),
                    JsonCodec.encodeUtf8(destination),
                )
            }
            return JsonCodec.decodeImportReport(report)
        }

        fun verifyDump(path: String): VerifyDumpReport {
            val report = translateErrors {
                Native.verifyDump(JsonCodec.encodeUtf8(path))
            }
            return JsonCodec.decodeVerifyDumpReport(report)
        }

        fun confirmDumpPublication(path: String) {
            translateErrors {
                Native.confirmDumpPublication(JsonCodec.encodeUtf8(path))
            }
        }

        private inline fun <T> translateErrors(block: () -> T): T = try {
            block()
        } catch (error: HawDBNativeException) {
            throw JsonCodec.decodeError(error.payload)
        }

        private fun transactionOpen(): HawDBException =
            HawDBException("transaction_open", "A transaction is already open on this handle")
    }
}
