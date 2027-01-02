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

import androidx.test.ext.junit.runners.AndroidJUnit4
import androidx.test.platform.app.InstrumentationRegistry
import java.io.File
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Assert.fail
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith

@RunWith(AndroidJUnit4::class)
class AndroidSandboxTest {
    private lateinit var sandboxRoot: File

    @Before
    fun setUp() {
        val context = InstrumentationRegistry.getInstrumentation().targetContext
        sandboxRoot = File(context.noBackupFilesDir, "hawdb-android-test")
        sandboxRoot.deleteRecursively()
        sandboxRoot.mkdirs()
    }

    @After
    fun tearDown() {
        if (::sandboxRoot.isInitialized) {
            sandboxRoot.deleteRecursively()
        }
    }

    @Test
    fun unanchoredOpenRefusesInsideAndroidAppSandbox() {
        val unanchored = File(sandboxRoot, "unanchored")
        try {
            Database.open(unanchored.path).close()
            fail("Expected unanchored open to fail syncing /data/user/0 ancestor")
        } catch (error: HawDBException) {
            assertEquals("storage_permission_denied", error.kind)
        }
    }

    @Test
    fun fullEngineLifecycleWorksInsideNoBackupFilesDir() {
        val context = InstrumentationRegistry.getInstrumentation().targetContext
        val dbName = "hawdb-android-lifecycle"
        val dbDir = File(context.noBackupFilesDir, dbName)
        val backupDir = File(sandboxRoot, "backup")
        val restoredDir = File(sandboxRoot, "restored")
        val dumpDir = File(sandboxRoot, "dump")
        val importedDir = File(sandboxRoot, "imported")
        dbDir.deleteRecursively()

        try {
            Database.openAndroid(context, dbName).use { db ->
                assertTrue(Database.version().startsWith("hawdb "))
                db.querySql("CREATE TABLE notes (id BIGINT PRIMARY KEY, body TEXT)")
                db.querySql("CREATE SEARCH INDEX notes_body_idx ON notes (body)")
                db.transaction { tx ->
                    tx.querySql(
                        "INSERT INTO notes (id, body) VALUES (1, 'hawdb embedded android storage')",
                    )
                    tx.querySql(
                        "INSERT INTO notes (id, body) VALUES (2, 'offline graph and vector search')",
                    )
                    tx.exec(
                        "CREATE (:Note {title: 'alpha', vec: \$v})",
                        mapOf("v" to Value.Vector(listOf(1.0, 0.0, 0.0, 0.0))),
                    )
                    tx.exec(
                        "CREATE (:Note {title: 'beta', vec: \$v})",
                        mapOf("v" to Value.Vector(listOf(0.0, 1.0, 0.0, 0.0))),
                    )
                }

                val fts = db.querySql(
                    "SELECT id, score FROM text_search('notes_body_idx', \$1, top_k => 5)",
                    listOf(Value.Text("embedded android")),
                )
                assertEquals(Value.Int64(1), fts.rows.first()[0])

                val vec = db.query(
                    "MATCH (n:Note) RETURN n.title AS title, cosine_distance(n.vec, \$q) AS d ORDER BY d LIMIT 1",
                    mapOf("q" to Value.Vector(listOf(0.95, 0.05, 0.0, 0.0))),
                )
                assertEquals(Value.Text("alpha"), vec.rows.first()[0])

                val scrub = db.scrub()
                assertTrue(scrub.checkedFileCount > 0uL)

                val backup = db.backup(backupDir.path)
                assertTrue(backup.fileCount > 0uL)

                val export = db.exportDump(dumpDir.path)
                assertTrue(export.tableRowCount >= 2uL)
                assertEquals(2uL, export.nodeCount)
                val verified = Database.verifyDump(dumpDir.path)
                assertEquals(export.manifestSha256, verified.manifestSha256)
                assertEquals(export.tableRowCount, verified.tableRowCount)
            }

            // Read-only reopen anchored at noBackupFilesDir.
            Database.openAndroid(
                context,
                dbName,
                OpenOptions(readOnly = true),
            ).use { db ->
                assertEquals(
                    listOf(listOf(Value.Int64(2))),
                    db.querySql("SELECT COUNT(*) FROM notes").rows,
                )
            }

            Database.restore(backupDir.path, restoredDir.path)
            Database.openInDirectory(
                sandboxRoot,
                "restored",
                OpenOptions(readOnly = true),
            ).use { db ->
                assertEquals(
                    listOf(listOf(Value.Int64(2))),
                    db.querySql("SELECT COUNT(*) FROM notes").rows,
                )
            }

            val imported = Database.importDump(dumpDir.path, importedDir.path)
            assertEquals(2uL, imported.nodeCount)
            Database.openInDirectory(
                sandboxRoot,
                "imported",
                OpenOptions(readOnly = true),
            ).use { db ->
                assertEquals(
                    listOf(listOf(Value.Int64(2))),
                    db.query("MATCH (n:Note) RETURN COUNT(n)").rows,
                )
            }
        } finally {
            dbDir.deleteRecursively()
        }
    }
}
