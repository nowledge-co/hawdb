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

import java.util.Base64

/**
 * Pure-Kotlin RFC 8259 JSON codec with bounded nesting and lossless 64-bit integers.
 *
 * Avoids `org.json` behavioral differences between Android and the host JVM test runner.
 */
internal object JsonCodec {
    private const val MAX_DEPTH = 128
    private const val HEX_DIGITS = "0123456789abcdef"

    fun encodeUtf8(text: String): ByteArray {
        var index = 0
        while (index < text.length) {
            val ch = text[index++]
            if (ch.isHighSurrogate()) {
                if (index >= text.length || !text[index].isLowSurrogate()) {
                    throw invalidArgument("unpaired UTF-16 high surrogate in string")
                }
                index++
            } else if (ch.isLowSurrogate()) {
                throw invalidArgument("unpaired UTF-16 low surrogate in string")
            }
        }
        return text.toByteArray(Charsets.UTF_8)
    }

    fun encodeOpenOptions(options: OpenOptions): ByteArray {
        val map = LinkedHashMap<String, Any?>()
        options.deploymentProfile?.let { map["deployment_profile"] = it.wireName }
        options.namespaceDurabilityAnchor?.let { map["namespace_durability_anchor"] = it }
        options.readOnly?.let { map["read_only"] = it }
        options.durability?.let { map["durability"] = it.wireName }
        options.maxReadResultRows?.let { map["max_read_result_rows"] = it }
        options.maxReadIntermediateRows?.let { map["max_read_intermediate_rows"] = it }
        options.maxReadResultPayloadBytes?.let { map["max_read_result_payload_bytes"] = it }
        options.relationalMonotonicAppendFastPath?.let {
            map["relational_monotonic_append_fast_path"] = it
        }
        options.releaseMappedPagesAfterSearch?.let {
            map["release_mapped_pages_after_search"] = it
        }
        options.diskCapacityPolicy?.let { policy ->
            val policyMap = LinkedHashMap<String, Any?>()
            policyMap["stop_percent"] = policy.stopPercent.toLong()
            policyMap["warning_percent"] = policy.warningPercent.toLong()
            policyMap["recovery_percent"] = policy.recoveryPercent.toLong()
            policy.maxBytes?.let { policyMap["max_bytes"] = it }
            map["disk_capacity_policy"] = policyMap
        }
        return encodeRaw(map)
    }

    fun encodeCypherParams(params: Map<String, Value>): ByteArray {
        val builder = StringBuilder()
        writeValueMap(builder, params, 0)
        return builder.toString().toByteArray(Charsets.UTF_8)
    }

    fun encodeSqlParams(params: List<Value>): ByteArray {
        val builder = StringBuilder()
        writeValueList(builder, params, 0)
        return builder.toString().toByteArray(Charsets.UTF_8)
    }

    fun decodeError(payload: ByteArray): HawDBException {
        val text = payload.toString(Charsets.UTF_8)
        val parsed = try {
            parseObject(text)
        } catch (_: HawDBException) {
            return HawDBException("invalid_response", text)
        }
        val kind = parsed["kind"] as? String ?: "invalid_response"
        val message = parsed["message"] as? String ?: text
        val details = parsed.filterKeys { it != "kind" && it != "message" }
        return HawDBException(kind, message, details)
    }

    fun decodeQueryResult(payload: ByteArray): QueryResult {
        val obj = parseObject(payload.toString(Charsets.UTF_8))
        val rawColumns = obj["columns"] as? List<*>
            ?: throw invalidResponse("missing columns array")
        val columns = rawColumns.map {
            it as? String ?: throw invalidResponse("column name must be a string")
        }
        val rawRows = obj["rows"] as? List<*>
            ?: throw invalidResponse("missing rows array")
        val rows = rawRows.map { rawRow ->
            val rowList = rawRow as? List<*>
                ?: throw invalidResponse("row entry must be an array")
            rowList.map(::toValue)
        }
        val counters = (obj["counters"] as? Map<*, *>)?.let { rawCounters ->
            fun counter(name: String): ULong {
                val value = rawCounters[name] ?: return 0uL
                return toULong(value, "counters.$name")
            }
            QueryCounters(
                nodesCreated = counter("nodes_created"),
                nodesDeleted = counter("nodes_deleted"),
                relationshipsCreated = counter("relationships_created"),
                relationshipsDeleted = counter("relationships_deleted"),
                propertiesSet = counter("properties_set"),
                labelsAdded = counter("labels_added"),
                labelsRemoved = counter("labels_removed"),
                indexesAdded = counter("indexes_added"),
                indexesRemoved = counter("indexes_removed"),
                constraintsAdded = counter("constraints_added"),
                constraintsRemoved = counter("constraints_removed"),
            )
        } ?: QueryCounters()
        return QueryResult(columns, rows, counters)
    }

    fun decodeBackupReport(payload: ByteArray): BackupReport {
        val obj = parseObject(payload.toString(Charsets.UTF_8))
        return BackupReport(
            generation = reqULong(obj, "generation"),
            checkpointCommitEpoch = reqULong(obj, "checkpoint_commit_epoch"),
            fileCount = reqULong(obj, "file_count"),
            totalBytes = reqULong(obj, "total_bytes"),
            manifestChecksum = reqULong(obj, "manifest_checksum"),
        )
    }

    fun decodeScrubReport(payload: ByteArray): ScrubReport {
        val obj = parseObject(payload.toString(Charsets.UTF_8))
        return ScrubReport(
            generation = reqULong(obj, "generation"),
            checkedFileCount = reqULong(obj, "checked_file_count"),
            checkedBytes = reqULong(obj, "checked_bytes"),
            sha256VerifiedFileCount = reqULong(obj, "sha256_verified_file_count"),
            walRecordCount = reqULong(obj, "wal_record_count"),
            walBytes = reqULong(obj, "wal_bytes"),
        )
    }

    fun decodeExportReport(payload: ByteArray): ExportReport {
        val obj = parseObject(payload.toString(Charsets.UTF_8))
        return ExportReport(
            dumpFormatVersion = reqInt(obj, "dump_format_version"),
            persistentFormatVersion = reqInt(obj, "persistent_format_version"),
            hawdbVersion = reqString(obj, "hawdb_version"),
            branch = obj["branch"]?.let { it as? String ?: throw invalidResponse("branch must be string or null") },
            commitEpoch = reqULong(obj, "commit_epoch"),
            tableCount = reqULong(obj, "table_count"),
            tableRowCount = reqULong(obj, "table_row_count"),
            nodeCount = reqULong(obj, "node_count"),
            relationshipCount = reqULong(obj, "relationship_count"),
            fileCount = reqULong(obj, "file_count"),
            totalBytes = reqULong(obj, "total_bytes"),
            manifestSha256 = reqString(obj, "manifest_sha256"),
        )
    }

    fun decodeImportReport(payload: ByteArray): ImportReport {
        val obj = parseObject(payload.toString(Charsets.UTF_8))
        return ImportReport(
            dumpFormatVersion = reqInt(obj, "dump_format_version"),
            sourceHawdbVersion = reqString(obj, "source_hawdb_version"),
            sourcePersistentFormatVersion = reqInt(obj, "source_persistent_format_version"),
            persistentFormatVersion = reqInt(obj, "persistent_format_version"),
            tableCount = reqULong(obj, "table_count"),
            tableRowCount = reqULong(obj, "table_row_count"),
            nodeCount = reqULong(obj, "node_count"),
            relationshipCount = reqULong(obj, "relationship_count"),
            fileCount = reqULong(obj, "file_count"),
            totalBytes = reqULong(obj, "total_bytes"),
            manifestSha256 = reqString(obj, "manifest_sha256"),
        )
    }

    fun decodeVerifyDumpReport(payload: ByteArray): VerifyDumpReport {
        val obj = parseObject(payload.toString(Charsets.UTF_8))
        return VerifyDumpReport(
            dumpFormatVersion = reqInt(obj, "dump_format_version"),
            sourceHawdbVersion = reqString(obj, "source_hawdb_version"),
            sourcePersistentFormatVersion = reqInt(obj, "source_persistent_format_version"),
            branch = obj["branch"]?.let { it as? String ?: throw invalidResponse("branch must be string or null") },
            commitEpoch = reqULong(obj, "commit_epoch"),
            tableCount = reqULong(obj, "table_count"),
            tableRowCount = reqULong(obj, "table_row_count"),
            nodeCount = reqULong(obj, "node_count"),
            relationshipCount = reqULong(obj, "relationship_count"),
            fileCount = reqULong(obj, "file_count"),
            totalBytes = reqULong(obj, "total_bytes"),
            manifestSha256 = reqString(obj, "manifest_sha256"),
        )
    }

    private fun reqString(obj: Map<String, Any?>, key: String): String =
        obj[key] as? String ?: throw invalidResponse("missing or invalid string field '$key'")

    private fun reqInt(obj: Map<String, Any?>, key: String): Int {
        val value = toULong(obj[key], key)
        if (value > Int.MAX_VALUE.toULong()) {
            throw invalidResponse("integer field '$key' exceeds Int range")
        }
        return value.toInt()
    }

    private fun reqULong(obj: Map<String, Any?>, key: String): ULong = toULong(obj[key], key)

    private fun toULong(raw: Any?, key: String): ULong = when (raw) {
        is ULong -> raw
        is Long -> if (raw >= 0L) raw.toULong() else throw invalidResponse("field '$key' must be non-negative")
        else -> throw invalidResponse("missing or invalid unsigned integer field '$key'")
    }

    private fun invalidResponse(detail: String): HawDBException =
        HawDBException("invalid_response", "Invalid native JSON response: $detail")

    private fun invalidArgument(detail: String): HawDBException =
        HawDBException("invalid_argument", detail)

    private fun toValue(raw: Any?): Value = when (raw) {
        null -> Value.Null
        is Boolean -> Value.Bool(raw)
        is Long -> Value.Int64(raw)
        is ULong -> throw invalidResponse("integer value $raw exceeds signed 64-bit range")
        is Double -> Value.Float64(raw)
        is String -> Value.Text(raw)
        is List<*> -> Value.ListValue(raw.map(::toValue))
        is Map<*, *> -> decodeMapOrTag(raw)
        else -> throw invalidResponse("unsupported JSON value type ${raw::class.simpleName}")
    }

    private fun decodeMapOrTag(raw: Map<*, *>): Value {
        if (raw.size == 1) {
            val entry = raw.entries.first()
            val key = entry.key as? String ?: throw invalidResponse("object key must be a string")
            val value = entry.value
            when (key) {
                "\$binary" -> if (value is String) {
                    val decoded = try {
                        Base64.getDecoder().decode(value)
                    } catch (error: IllegalArgumentException) {
                        throw invalidResponse("invalid base64 in \$binary: ${error.message}")
                    }
                    return Value.Bytes(decoded)
                }
                "\$decimal" -> if (value is String) return Value.Decimal(value)
                "\$uuid" -> if (value is String) return Value.Uuid(value)
                "\$date" -> if (value is String) return Value.Date(value)
                "\$localtime" -> if (value is String) return Value.LocalTime(value)
                "\$localdatetime" -> if (value is String) return Value.LocalDateTime(value)
                "\$datetime" -> if (value is String) return Value.DateTime(value)
                "\$duration" -> if (value is String) return Value.Duration(value)
                "\$vector" -> if (value is List<*>) {
                    val coords = value.map { item ->
                        when (item) {
                            is Double -> item
                            is Long -> item.toDouble()
                            is ULong -> item.toDouble()
                            else -> throw invalidResponse("\$vector elements must be numbers")
                        }
                    }
                    return Value.Vector(coords)
                }
            }
        }
        return Value.MapValue(
            buildMap(raw.size) {
                for ((k, v) in raw) {
                    val name = k as? String ?: throw invalidResponse("object key must be a string")
                    put(name, toValue(v))
                }
            },
        )
    }

    private fun encodeRaw(value: Any?): ByteArray {
        val builder = StringBuilder()
        writeRaw(builder, value, 0)
        return builder.toString().toByteArray(Charsets.UTF_8)
    }

    private fun writeRaw(out: StringBuilder, value: Any?, depth: Int) {
        if (depth > MAX_DEPTH) throw invalidArgument("JSON nesting exceeds $MAX_DEPTH")
        when (value) {
            null -> out.append("null")
            is Boolean -> out.append(if (value) "true" else "false")
            is Long -> out.append(value)
            is ULong -> out.append(value.toString())
            is Double -> {
                if (!value.isFinite()) throw invalidArgument("non-finite floating-point value is not supported")
                out.append(value)
            }
            is String -> writeString(out, value)
            is Map<*, *> -> {
                out.append('{')
                var first = true
                for ((k, v) in value) {
                    if (!first) out.append(',')
                    first = false
                    writeString(out, k as String)
                    out.append(':')
                    writeRaw(out, v, depth + 1)
                }
                out.append('}')
            }
            else -> throw invalidArgument("unsupported option value type ${value::class.simpleName}")
        }
    }

    private fun writeValue(out: StringBuilder, value: Value, depth: Int) {
        if (depth > MAX_DEPTH) throw invalidArgument("JSON nesting exceeds $MAX_DEPTH")
        when (value) {
            Value.Null -> out.append("null")
            is Value.Bool -> out.append(if (value.value) "true" else "false")
            is Value.Int64 -> out.append(value.value)
            is Value.Float64 -> {
                if (!value.value.isFinite()) {
                    throw invalidArgument("non-finite floating-point parameter is not supported")
                }
                out.append(value.value)
            }
            is Value.Text -> writeString(out, value.value)
            is Value.Bytes -> {
                out.append("{\"\$binary\":")
                writeString(out, Base64.getEncoder().encodeToString(value.bytes))
                out.append('}')
            }
            is Value.ListValue -> writeValueList(out, value.items, depth + 1)
            is Value.MapValue -> writeValueMap(out, value.entries, depth + 1)
            is Value.Decimal -> writeTaggedString(out, "\$decimal", value.value)
            is Value.Uuid -> writeTaggedString(out, "\$uuid", value.value)
            is Value.Date -> writeTaggedString(out, "\$date", value.value)
            is Value.LocalTime -> writeTaggedString(out, "\$localtime", value.value)
            is Value.LocalDateTime -> writeTaggedString(out, "\$localdatetime", value.value)
            is Value.DateTime -> writeTaggedString(out, "\$datetime", value.value)
            is Value.Duration -> writeTaggedString(out, "\$duration", value.value)
            is Value.Vector -> {
                out.append("{\"\$vector\":[")
                value.values.forEachIndexed { index, coord ->
                    if (index > 0) out.append(',')
                    if (!coord.isFinite()) {
                        throw invalidArgument("non-finite vector coordinate is not supported")
                    }
                    out.append(coord)
                }
                out.append("]}")
            }
        }
    }

    private fun writeTaggedString(out: StringBuilder, tag: String, text: String) {
        out.append("{\"")
        out.append(tag)
        out.append("\":")
        writeString(out, text)
        out.append('}')
    }

    private fun writeValueList(out: StringBuilder, items: List<Value>, depth: Int) {
        if (depth > MAX_DEPTH) throw invalidArgument("JSON nesting exceeds $MAX_DEPTH")
        out.append('[')
        items.forEachIndexed { index, item ->
            if (index > 0) out.append(',')
            writeValue(out, item, depth)
        }
        out.append(']')
    }

    private fun writeValueMap(out: StringBuilder, entries: Map<String, Value>, depth: Int) {
        if (depth > MAX_DEPTH) throw invalidArgument("JSON nesting exceeds $MAX_DEPTH")
        out.append('{')
        var first = true
        for ((key, value) in entries) {
            if (!first) out.append(',')
            first = false
            writeString(out, key)
            out.append(':')
            writeValue(out, value, depth)
        }
        out.append('}')
    }

    private fun writeString(out: StringBuilder, text: String) {
        out.append('"')
        var index = 0
        while (index < text.length) {
            val ch = text[index++]
            when (ch) {
                '"' -> out.append("\\\"")
                '\\' -> out.append("\\\\")
                '\b' -> out.append("\\b")
                '\u000C' -> out.append("\\f")
                '\n' -> out.append("\\n")
                '\r' -> out.append("\\r")
                '\t' -> out.append("\\t")
                else -> when {
                    ch.isHighSurrogate() -> {
                        if (index >= text.length || !text[index].isLowSurrogate()) {
                            throw invalidArgument("unpaired UTF-16 high surrogate in string")
                        }
                        out.append(ch)
                        out.append(text[index++])
                    }
                    ch.isLowSurrogate() -> {
                        throw invalidArgument("unpaired UTF-16 low surrogate in string")
                    }
                    ch.code < 0x20 -> {
                        val code = ch.code
                        out.append("\\u00")
                        out.append(HEX_DIGITS[(code ushr 4) and 0xF])
                        out.append(HEX_DIGITS[code and 0xF])
                    }
                    else -> out.append(ch)
                }
            }
        }
        out.append('"')
    }

    private fun parseObject(text: String): Map<String, Any?> {
        val parser = Parser(text)
        val value = parser.parseValue(0)
        parser.skipWhitespace()
        if (!parser.isAtEnd()) throw invalidResponse("trailing characters after JSON document")
        @Suppress("UNCHECKED_CAST")
        return value as? Map<String, Any?> ?: throw invalidResponse("expected JSON object")
    }

    private class Parser(private val text: String) {
        private var pos = 0

        fun isAtEnd(): Boolean = pos >= text.length

        fun skipWhitespace() {
            while (pos < text.length) {
                when (text[pos]) {
                    ' ', '\t', '\r', '\n' -> pos++
                    else -> return
                }
            }
        }

        fun parseValue(depth: Int): Any? {
            if (depth > MAX_DEPTH) throw invalidResponse("JSON nesting exceeds $MAX_DEPTH")
            skipWhitespace()
            if (isAtEnd()) throw invalidResponse("unexpected end of JSON input")
            return when (text[pos]) {
                '{' -> parseObject(depth + 1)
                '[' -> parseArray(depth + 1)
                '"' -> parseString()
                't' -> parseLiteral("true", true)
                'f' -> parseLiteral("false", false)
                'n' -> parseLiteral("null", null)
                '-', in '0'..'9' -> parseNumber()
                else -> throw invalidResponse("unexpected character '${text[pos]}' at index $pos")
            }
        }

        private fun parseLiteral(literal: String, value: Any?): Any? {
            if (!text.startsWith(literal, pos)) {
                throw invalidResponse("expected '$literal' at index $pos")
            }
            pos += literal.length
            return value
        }

        private fun parseObject(depth: Int): Map<String, Any?> {
            if (depth > MAX_DEPTH) throw invalidResponse("JSON nesting exceeds $MAX_DEPTH")
            pos++ // '{'
            val map = LinkedHashMap<String, Any?>()
            skipWhitespace()
            if (pos < text.length && text[pos] == '}') {
                pos++
                return map
            }
            while (true) {
                skipWhitespace()
                if (isAtEnd() || text[pos] != '"') {
                    throw invalidResponse("expected object key string at index $pos")
                }
                val key = parseString()
                skipWhitespace()
                if (isAtEnd() || text[pos] != ':') {
                    throw invalidResponse("expected ':' after object key at index $pos")
                }
                pos++
                map[key] = parseValue(depth)
                skipWhitespace()
                if (isAtEnd()) throw invalidResponse("unterminated JSON object")
                when (text[pos]) {
                    ',' -> pos++
                    '}' -> {
                        pos++
                        return map
                    }
                    else -> throw invalidResponse("expected ',' or '}' in object at index $pos")
                }
            }
        }

        private fun parseArray(depth: Int): List<Any?> {
            if (depth > MAX_DEPTH) throw invalidResponse("JSON nesting exceeds $MAX_DEPTH")
            pos++ // '['
            val list = ArrayList<Any?>()
            skipWhitespace()
            if (pos < text.length && text[pos] == ']') {
                pos++
                return list
            }
            while (true) {
                list.add(parseValue(depth))
                skipWhitespace()
                if (isAtEnd()) throw invalidResponse("unterminated JSON array")
                when (text[pos]) {
                    ',' -> pos++
                    ']' -> {
                        pos++
                        return list
                    }
                    else -> throw invalidResponse("expected ',' or ']' in array at index $pos")
                }
            }
        }

        private fun parseString(): String {
            pos++ // '"'
            val out = StringBuilder()
            while (pos < text.length) {
                val ch = text[pos++]
                when (ch) {
                    '"' -> return out.toString()
                    '\\' -> {
                        if (isAtEnd()) throw invalidResponse("unterminated escape sequence")
                        val esc = text[pos++]
                        when (esc) {
                            '"' -> out.append('"')
                            '\\' -> out.append('\\')
                            '/' -> out.append('/')
                            'b' -> out.append('\b')
                            'f' -> out.append('\u000C')
                            'n' -> out.append('\n')
                            'r' -> out.append('\r')
                            't' -> out.append('\t')
                            'u' -> {
                                val unit = parseHexUnit()
                                if (unit.isHighSurrogate()) {
                                    if (pos + 6 > text.length || text[pos] != '\\' || text[pos + 1] != 'u') {
                                        throw invalidResponse("unpaired UTF-16 high surrogate escape")
                                    }
                                    pos += 2
                                    val low = parseHexUnit()
                                    if (!low.isLowSurrogate()) {
                                        throw invalidResponse("unpaired UTF-16 high surrogate escape")
                                    }
                                    out.append(unit)
                                    out.append(low)
                                } else if (unit.isLowSurrogate()) {
                                    throw invalidResponse("unpaired UTF-16 low surrogate escape")
                                } else {
                                    out.append(unit)
                                }
                            }
                            else -> throw invalidResponse("invalid escape '\\$esc'")
                        }
                    }
                    else -> {
                        if (ch.code < 0x20) {
                            throw invalidResponse("unescaped control character in JSON string")
                        }
                        out.append(ch)
                    }
                }
            }
            throw invalidResponse("unterminated JSON string")
        }

        private fun parseHexUnit(): Char {
            if (pos + 4 > text.length) throw invalidResponse("truncated unicode escape")
            var code = 0
            repeat(4) {
                val digit = text[pos++].digitToIntOrNull(16)
                    ?: throw invalidResponse("invalid hex digit in unicode escape")
                code = (code shl 4) or digit
            }
            return code.toChar()
        }

        private fun parseNumber(): Any {
            val start = pos
            if (text[pos] == '-') pos++
            if (isAtEnd()) throw invalidResponse("invalid JSON number")
            if (text[pos] == '0') {
                pos++
            } else if (text[pos] in '1'..'9') {
                while (pos < text.length && text[pos] in '0'..'9') pos++
            } else {
                throw invalidResponse("invalid JSON number at index $pos")
            }
            var isFloat = false
            if (pos < text.length && text[pos] == '.') {
                isFloat = true
                pos++
                if (isAtEnd() || text[pos] !in '0'..'9') {
                    throw invalidResponse("invalid fractional number at index $pos")
                }
                while (pos < text.length && text[pos] in '0'..'9') pos++
            }
            if (pos < text.length && (text[pos] == 'e' || text[pos] == 'E')) {
                isFloat = true
                pos++
                if (pos < text.length && (text[pos] == '+' || text[pos] == '-')) pos++
                if (isAtEnd() || text[pos] !in '0'..'9') {
                    throw invalidResponse("invalid exponent at index $pos")
                }
                while (pos < text.length && text[pos] in '0'..'9') pos++
            }
            val token = text.substring(start, pos)
            if (isFloat) {
                val parsed = token.toDoubleOrNull()
                    ?: throw invalidResponse("invalid float token '$token'")
                if (!parsed.isFinite()) throw invalidResponse("non-finite float token '$token'")
                return parsed
            }
            token.toLongOrNull()?.let { return it }
            if (!token.startsWith('-')) {
                token.toULongOrNull()?.let { return it }
            }
            throw invalidResponse("integer token '$token' exceeds 64-bit range")
        }
    }
}
