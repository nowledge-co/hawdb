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

/** Typed error returned by the native HawDB engine or binding contract checks. */
class HawDBException(
    val kind: String,
    override val message: String,
    val details: Map<String, Any?> = emptyMap(),
    cause: Throwable? = null,
) : RuntimeException("$kind: $message", cause)

/** Thrown when both a transaction body and the subsequent rollback fail. */
class TransactionRollbackException(
    val originalError: Throwable,
    val rollbackError: Throwable,
) : RuntimeException(
    "Transaction failed (${originalError.message}) and rollback failed (${rollbackError.message})",
    originalError,
) {
    init {
        addSuppressed(rollbackError)
    }
}

/** Internal carrier raised by JNI so UTF-8 JSON error bytes bypass Modified UTF-8. */
internal class HawDBNativeException(val payload: ByteArray) : RuntimeException()
