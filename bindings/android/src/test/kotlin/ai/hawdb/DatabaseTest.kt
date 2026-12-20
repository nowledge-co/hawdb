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

import java.io.File
import java.nio.file.Files
import java.nio.file.attribute.PosixFilePermissions
import java.util.concurrent.Executors
import java.util.concurrent.Future
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Assert.fail
import org.junit.Test

class DatabaseTest {
    private fun tempDir(prefix: String): File {
        val dir = Files.createTempDirectory(prefix).toFile()
        return dir
    }

    private fun deleteTree(file: File) {
        if (file.exists()) file.deleteRecursively()
    }

    private fun assertKind(kind: String, block: () -> Unit) {
        try {
            block()
            fail("Expected HawDBException($kind)")
        } catch (error: HawDBException) {
            assertEquals("Unexpected error: $error", kind, error.kind)
        }
    }

    @Test
    fun versionAndFormatVersionsAreReported() {
        assertTrue(Database.version().startsWith("hawdb "))
        assertTrue(Database.formatVersion() > 0)
        assertTrue(Database.dumpFormatVersion() > 0)
    }

    @Test
    fun sqlPreservesInt64BoundsUnicodeEmbeddedNulAndBytes() {
        Database.inMemory().use { db ->
            db.querySql(
                "CREATE TABLE items (id BIGINT PRIMARY KEY, body TEXT, raw BYTEA)",
            )
            val text = "Ada\u0000\uD83D\uDE80\u4E16\u754C"
            val bytes = byteArrayOf(0, 1, 127, -128, -1)
            db.querySql(
                "INSERT INTO items (id, body, raw) VALUES ($1, $2, $3)",
                listOf(Value.Int64(Long.MAX_VALUE), Value.Text(text), Value.Bytes(bytes)),
            )
            db.querySql(
                "INSERT INTO items (id, body, raw) VALUES ($1, $2, $3)",
                listOf(Value.Int64(Long.MIN_VALUE), Value.Null, Value.Null),
            )
            val result = db.querySql("SELECT id, body, raw FROM items ORDER BY id")
            assertEquals(listOf("id", "body", "raw"), result.columns)
            assertEquals(
                listOf(
                    listOf(Value.Int64(Long.MIN_VALUE), Value.Null, Value.Null),
                    listOf(Value.Int64(Long.MAX_VALUE), Value.Text(text), Value.Bytes(bytes)),
                ),
                result.rows,
            )
        }
    }

    @Test
    fun cypherTaggedValuesAndCountersRoundTrip() {
        Database.inMemory().use { db ->
            val values = listOf(
                Value.Bool(true),
                Value.Null,
                Value.Int64(9_007_199_254_740_993L),
                Value.Float64(1.25),
                Value.Text("\u4E16\u754C\u0000\uD83D\uDE80"),
                Value.ListValue(emptyList()),
                Value.MapValue(mapOf("camelCase" to Value.Text("preserved"))),
                Value.Bytes(byteArrayOf(0, -1)),
                Value.Uuid("12345678-1234-1234-1234-123456789abc"),
                Value.Decimal("12345678901234567890.123456789"),
                Value.Date("2026-10-30"),
                Value.LocalTime("12:30:00.500"),
                Value.LocalDateTime("2026-10-30T12:30:00"),
                Value.DateTime("2026-10-30T12:00:00+02:00"),
                Value.Duration("P1M2DT3.5S"),
                Value.Vector(listOf(0.5, 0.25, -0.75)),
            )
            for (value in values) {
                val res = db.query(
                    "UNWIND [0] AS ignored RETURN \$v AS value",
                    mapOf("v" to value),
                )
                assertEquals(listOf(listOf(value)), res.rows)
            }
            val created = db.query(
                "CREATE (:Person {name: \$name})",
                mapOf("name" to Value.Text("Ada")),
            )
            assertTrue(created.counters.containsUpdates())
            assertEquals(1uL, created.counters.nodesCreated)
            assertEquals(
                listOf(mapOf("name" to Value.Text("Ada"))),
                db.query("MATCH (p:Person) RETURN p.name AS name").dicts(),
            )
            assertKind("invalid_argument") {
                db.query("RETURN \$x", mapOf("x" to Value.Float64(Double.NaN)))
            }
            assertKind("invalid_argument") {
                db.query("RETURN \$x", mapOf("x" to Value.Text("\uD800")))
            }
            assertKind("invalid_response") {
                JsonCodec.decodeQueryResult("""{"columns":["n"],"rows":[[18446744073709551616]]}""".toByteArray(Charsets.UTF_8))
            }
            assertKind("invalid_response") {
                JsonCodec.decodeQueryResult("""{"columns":["s"],"rows":[["\uD800"]]}""".toByteArray(Charsets.UTF_8))
            }
        }
    }

    @Test
    fun vectorAndFtsBm25WorkTogether() {
        Database.inMemory().use { db ->
            db.querySql("CREATE TABLE notes (id BIGINT PRIMARY KEY, body TEXT)")
            db.querySql("CREATE SEARCH INDEX notes_body_idx ON notes (body)")
            db.querySql(
                "INSERT INTO notes (id, body) VALUES (1, 'android sqlite embedded database')",
            )
            db.querySql(
                "INSERT INTO notes (id, body) VALUES (2, 'cypher graph vector search engine')",
            )
            val fts = db.querySql(
                "SELECT id, score FROM text_search('notes_body_idx', \$1, top_k => 5)",
                listOf(Value.Text("embedded database")),
            )
            assertEquals(Value.Int64(1), fts.rows.first()[0])

            db.query(
                "CREATE (:Embedding {name: 'a', vec: \$v})",
                mapOf("v" to Value.Vector(listOf(1.0, 0.0, 0.0))),
            )
            db.query(
                "CREATE (:Embedding {name: 'b', vec: \$v})",
                mapOf("v" to Value.Vector(listOf(0.0, 1.0, 0.0))),
            )
            val vec = db.query(
                "MATCH (e:Embedding) RETURN e.name AS name, cosine_distance(e.vec, \$q) AS d ORDER BY d LIMIT 1",
                mapOf("q" to Value.Vector(listOf(0.9, 0.1, 0.0))),
            )
            assertEquals(Value.Text("a"), vec.rows.first()[0])
        }
    }

    @Test
    fun transactionsCommitRollbackAndGuardMisuse() {
        val dir = tempDir("hawdb-kt-tx")
        try {
            val dbPath = File(dir, "db").path
            Database.open(dbPath).use { db ->
                db.querySql("CREATE TABLE events (id BIGINT PRIMARY KEY)")
                val committed = db.transaction { tx ->
                    tx.querySql("INSERT INTO events (id) VALUES (1)")
                    tx.exec("CREATE (:Event {id: 1})")
                    assertKind("transaction_open") { db.close() }
                    assertKind("transaction_open") { db.querySql("SELECT id FROM events") }
                    assertKind("transaction_open") { db.transaction { } }
                    42
                }
                assertEquals(42, committed)

                var escaped: Transaction? = null
                try {
                    db.transaction { tx ->
                        escaped = tx
                        tx.querySql("INSERT INTO events (id) VALUES (2)")
                        throw IllegalStateException("abort")
                    }
                    fail("Expected abort exception")
                } catch (error: IllegalStateException) {
                    assertEquals("abort", error.message)
                }
                assertKind("no_transaction") { escaped!!.querySql("SELECT 1") }
                assertEquals(
                    listOf(listOf(Value.Int64(1))),
                    db.querySql("SELECT id FROM events ORDER BY id").rows,
                )
            }
        } finally {
            deleteTree(dir)
        }
    }

    @Test
    fun budgetsInvalidOptionsAndCloseSemantics() {
        val dir = tempDir("hawdb-kt-opts")
        try {
            val bad = File(dir, "bad")
            assertKind("invalid_argument") {
                Database.open(bad.path, OpenOptions(maxReadResultPayloadBytes = 0uL))
            }
            assertKind("invalid_argument") {
                Database.open(
                    bad.path,
                    OpenOptions(
                        diskCapacityPolicy = DiskCapacityPolicy(
                            stopPercent = 50,
                            warningPercent = 40,
                            recoveryPercent = 60,
                        ),
                    ),
                )
            }
            assertKind("invalid_argument") {
                Database.open(File(dir, "\uD800").path)
            }
            assertFalse(bad.exists())

            val configured = File(dir, "configured")
            Database.open(
                configured.path,
                OpenOptions(
                    deploymentProfile = DeploymentProfile.MOBILE_EMBEDDED,
                    durability = Durability.SYNC_ON_CHECKPOINT,
                    maxReadIntermediateRows = 16uL,
                    relationalMonotonicAppendFastPath = true,
                    releaseMappedPagesAfterSearch = true,
                    diskCapacityPolicy = DiskCapacityPolicy(
                        stopPercent = 1,
                        warningPercent = 2,
                        recoveryPercent = 3,
                        maxBytes = 1024uL * 1024uL * 1024uL,
                    ),
                ),
            ).use { db ->
                db.querySql("CREATE TABLE tuned (id BIGINT PRIMARY KEY)")
                db.querySql("INSERT INTO tuned (id) VALUES (1)")
            }
            Database.open(configured.path, OpenOptions(readOnly = true)).use { db ->
                assertEquals(
                    listOf(listOf(Value.Int64(1))),
                    db.querySql("SELECT id FROM tuned").rows,
                )
            }

            val dbFile = File(dir, "bounded")
            Database.open(dbFile.path).use { db ->
                db.querySql("CREATE TABLE rows_t (id BIGINT PRIMARY KEY)")
                db.querySql("INSERT INTO rows_t (id) VALUES (1), (2), (3)")
            }
            Database.open(dbFile.path, OpenOptions(maxReadResultRows = 2uL)).use { db ->
                assertEquals(2, db.querySql("SELECT id FROM rows_t WHERE id <= 2 ORDER BY id").rows.size)
                assertKind("resource_budget_exceeded") {
                    db.querySql("SELECT id FROM rows_t ORDER BY id")
                }
            }

            val mem = Database.inMemory()
            assertKind("invalid_argument") { mem.query("RETURN '\uD800'") }
            mem.close()
            mem.close()
            assertKind("closed") { mem.query("RETURN 1") }
            assertKind("closed") { mem.transaction { } }
        } finally {
            deleteTree(dir)
        }
    }

    @Test
    fun openInDirectoryAnchorsUnderExecuteOnlyParentAndSupportsMaintenanceAndDump() {
        val root = tempDir("hawdb-kt-sandbox")
        val outer = File(root, "outer")
        val appDir = File(outer, "app")
        appDir.mkdirs()
        val originalPerms = Files.getPosixFilePermissions(outer.toPath())
        try {
            Files.setPosixFilePermissions(
                outer.toPath(),
                PosixFilePermissions.fromString("--x--x--x"),
            )
            // Root or CAP_DAC_OVERRIDE bypasses directory mode 0111; skip the refusal assertion there.
            val restricted = outer.list() == null
            if (restricted) {
                try {
                    Database.open(File(appDir, "unanchored").path).close()
                    fail("Unanchored open must fail under execute-only parent")
                } catch (_: HawDBException) {
                }
            }

            assertKind("invalid_argument") {
                Database.openInDirectory(appDir, "../escape")
            }

            val backupDir = File(appDir, "backup")
            val restoredDir = File(appDir, "restored")
            val dumpDir = File(appDir, "dump")
            val importedDir = File(appDir, "imported")

            Database.openInDirectory(appDir, "graph").use { db ->
                db.querySql("CREATE TABLE docs (id BIGINT PRIMARY KEY, title TEXT)")
                db.querySql("INSERT INTO docs (id, title) VALUES (1, 'sandbox')")
                db.exec("CREATE (:Doc {title: 'graph'})")

                val scrub = db.scrub()
                assertTrue(scrub.checkedFileCount > 0uL)

                val backup = db.backup(backupDir.path)
                assertTrue(backup.fileCount > 0uL)

                val export = db.exportDump(dumpDir.path)
                assertTrue(export.tableRowCount >= 1uL)
                assertEquals(1uL, export.nodeCount)

                val verified = Database.verifyDump(dumpDir.path)
                assertEquals(export.manifestSha256, verified.manifestSha256)
                assertEquals(export.tableRowCount, verified.tableRowCount)
                Database.confirmDumpPublication(dumpDir.path)
            }

            val restored = Database.restore(backupDir.path, restoredDir.path)
            assertTrue(restored.fileCount > 0uL)
            Database.openInDirectory(
                appDir,
                "restored",
                OpenOptions(readOnly = true),
            ).use { db ->
                assertEquals(
                    listOf(listOf(Value.Text("sandbox"))),
                    db.querySql("SELECT title FROM docs").rows,
                )
            }

            val imported = Database.importDump(dumpDir.path, importedDir.path)
            assertEquals(1uL, imported.nodeCount)
            assertTrue(imported.tableRowCount >= 1uL)
            Database.openInDirectory(
                appDir,
                "imported",
                OpenOptions(readOnly = true),
            ).use { db ->
                assertEquals(
                    listOf(listOf(Value.Text("graph"))),
                    db.query("MATCH (d:Doc) RETURN d.title").rows,
                )
            }
        } finally {
            Files.setPosixFilePermissions(outer.toPath(), originalPerms)
            deleteTree(root)
        }
    }

    @Test
    fun concurrentCallsAreSerializedPerHandle() {
        Database.inMemory().use { db ->
            val pool = Executors.newFixedThreadPool(4)
            try {
                val futures = mutableListOf<Future<Long>>()
                for (i in 1L..20L) {
                    futures.add(
                        pool.submit<Long> {
                            val res = db.query(
                                "UNWIND [0] AS x RETURN \$n AS n",
                                mapOf("n" to Value.Int64(i)),
                            )
                            (res.rows[0][0] as Value.Int64).value
                        },
                    )
                }
                assertEquals((1L..20L).toList(), futures.map { it.get() })
            } finally {
                pool.shutdown()
            }
        }
    }
}
