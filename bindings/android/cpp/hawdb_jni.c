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

#include <jni.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdlib.h>

#include "../../ffi/include/hawdb_ffi.h"

typedef struct {
    const char *ptr;
    uintptr_t len;
    bool owned;
} HawdbJniBytes;

static const char EMPTY_UTF8[] = "";

static bool copy_bytes(JNIEnv *env, jbyteArray array, HawdbJniBytes *out) {
    out->ptr = NULL;
    out->len = 0;
    out->owned = false;
    if (array == NULL) {
        return true;
    }
    jsize length = (*env)->GetArrayLength(env, array);
    if ((*env)->ExceptionCheck(env)) {
        return false;
    }
    if (length < 0) {
        return false;
    }
    if (length == 0) {
        out->ptr = EMPTY_UTF8;
        out->len = 0;
        out->owned = false;
        return true;
    }
    char *buffer = (char *)malloc((size_t)length);
    if (buffer == NULL) {
        jclass oom = (*env)->FindClass(env, "java/lang/OutOfMemoryError");
        if (oom != NULL) {
            (*env)->ThrowNew(env, oom, "hawdb: failed to allocate JNI input buffer");
        }
        return false;
    }
    (*env)->GetByteArrayRegion(env, array, 0, length, (jbyte *)buffer);
    if ((*env)->ExceptionCheck(env)) {
        free(buffer);
        return false;
    }
    out->ptr = buffer;
    out->len = (uintptr_t)length;
    out->owned = true;
    return true;
}

static void release_bytes(HawdbJniBytes *bytes) {
    if (bytes->owned && bytes->ptr != NULL) {
        free((void *)bytes->ptr);
    }
    bytes->ptr = NULL;
    bytes->len = 0;
    bytes->owned = false;
}

static jbyteArray buffer_to_jbytes(JNIEnv *env, struct HawdbBuffer *buffer) {
    jbyteArray result = NULL;
    if (buffer->len > (uintptr_t)INT32_MAX) {
        jclass oom = (*env)->FindClass(env, "java/lang/OutOfMemoryError");
        if (oom != NULL) {
            (*env)->ThrowNew(env, oom, "hawdb: native buffer exceeds Java array limit");
        }
        hawdb_buffer_free(buffer);
        return NULL;
    }
    jsize length = (jsize)buffer->len;
    result = (*env)->NewByteArray(env, length);
    if (result != NULL && length > 0 && buffer->ptr != NULL) {
        (*env)->SetByteArrayRegion(env, result, 0, length, (const jbyte *)buffer->ptr);
        if ((*env)->ExceptionCheck(env)) {
            (*env)->DeleteLocalRef(env, result);
            result = NULL;
        }
    }
    hawdb_buffer_free(buffer);
    return result;
}

static void throw_native_error(JNIEnv *env, struct HawdbBuffer *error_buffer) {
    jbyteArray payload = buffer_to_jbytes(env, error_buffer);
    if (payload == NULL || (*env)->ExceptionCheck(env)) {
        return;
    }
    jclass cls = (*env)->FindClass(env, "ai/hawdb/HawDBNativeException");
    if (cls == NULL) {
        (*env)->DeleteLocalRef(env, payload);
        return;
    }
    jmethodID ctor = (*env)->GetMethodID(env, cls, "<init>", "([B)V");
    if (ctor == NULL) {
        (*env)->DeleteLocalRef(env, cls);
        (*env)->DeleteLocalRef(env, payload);
        return;
    }
    jobject exception = (*env)->NewObject(env, cls, ctor, payload);
    (*env)->DeleteLocalRef(env, cls);
    (*env)->DeleteLocalRef(env, payload);
    if (exception != NULL) {
        (*env)->Throw(env, (jthrowable)exception);
        (*env)->DeleteLocalRef(env, exception);
    }
}

static struct HawdbDatabase *as_handle(jlong handle) {
    return (struct HawdbDatabase *)(uintptr_t)handle;
}

static jbyteArray run_query(
    JNIEnv *env,
    jlong handle,
    jbyteArray statement_bytes,
    jbyteArray params_bytes,
    jboolean is_sql,
    jboolean in_transaction
) {
    HawdbJniBytes statement = {0};
    HawdbJniBytes params = {0};
    if (!copy_bytes(env, statement_bytes, &statement)) {
        return NULL;
    }
    if (!copy_bytes(env, params_bytes, &params)) {
        release_bytes(&statement);
        return NULL;
    }
    struct HawdbBuffer result = {0};
    struct HawdbBuffer error = {0};
    bool ok;
    if (in_transaction) {
        ok = is_sql
            ? hawdb_transaction_query_sql(
                as_handle(handle), statement.ptr, statement.len, params.ptr, params.len, &result, &error
              )
            : hawdb_transaction_query(
                as_handle(handle), statement.ptr, statement.len, params.ptr, params.len, &result, &error
              );
    } else {
        ok = is_sql
            ? hawdb_query_sql(
                as_handle(handle), statement.ptr, statement.len, params.ptr, params.len, &result, &error
              )
            : hawdb_query(
                as_handle(handle), statement.ptr, statement.len, params.ptr, params.len, &result, &error
              );
    }
    release_bytes(&params);
    release_bytes(&statement);
    if (!ok) {
        hawdb_buffer_free(&result);
        throw_native_error(env, &error);
        return NULL;
    }
    hawdb_buffer_free(&error);
    return buffer_to_jbytes(env, &result);
}

JNIEXPORT jbyteArray JNICALL
Java_ai_hawdb_Native_version(JNIEnv *env, jclass clazz) {
    (void)clazz;
    struct HawdbBuffer out = {0};
    hawdb_version(&out);
    return buffer_to_jbytes(env, &out);
}

JNIEXPORT jint JNICALL
Java_ai_hawdb_Native_formatVersion(JNIEnv *env, jclass clazz) {
    (void)env;
    (void)clazz;
    return (jint)hawdb_format_version();
}

JNIEXPORT jint JNICALL
Java_ai_hawdb_Native_dumpFormatVersion(JNIEnv *env, jclass clazz) {
    (void)env;
    (void)clazz;
    return (jint)hawdb_dump_format_version();
}

JNIEXPORT jlong JNICALL
Java_ai_hawdb_Native_open(JNIEnv *env, jclass clazz, jbyteArray path_bytes, jbyteArray options_bytes) {
    (void)clazz;
    HawdbJniBytes path = {0};
    HawdbJniBytes options = {0};
    if (!copy_bytes(env, path_bytes, &path)) {
        return 0;
    }
    if (!copy_bytes(env, options_bytes, &options)) {
        release_bytes(&path);
        return 0;
    }
    struct HawdbBuffer error = {0};
    struct HawdbDatabase *db = hawdb_open(path.ptr, path.len, options.ptr, options.len, &error);
    release_bytes(&options);
    release_bytes(&path);
    if (db == NULL) {
        throw_native_error(env, &error);
        return 0;
    }
    hawdb_buffer_free(&error);
    return (jlong)(uintptr_t)db;
}

JNIEXPORT jlong JNICALL
Java_ai_hawdb_Native_openInMemory(JNIEnv *env, jclass clazz) {
    (void)clazz;
    struct HawdbBuffer error = {0};
    struct HawdbDatabase *db = hawdb_open_in_memory(&error);
    if (db == NULL) {
        throw_native_error(env, &error);
        return 0;
    }
    hawdb_buffer_free(&error);
    return (jlong)(uintptr_t)db;
}

JNIEXPORT void JNICALL
Java_ai_hawdb_Native_close(JNIEnv *env, jclass clazz, jlong handle) {
    (void)env;
    (void)clazz;
    if (handle != 0) {
        hawdb_close(as_handle(handle));
    }
}

JNIEXPORT jbyteArray JNICALL
Java_ai_hawdb_Native_query(
    JNIEnv *env,
    jclass clazz,
    jlong handle,
    jbyteArray statement_bytes,
    jbyteArray params_bytes,
    jboolean is_sql,
    jboolean in_transaction
) {
    (void)clazz;
    return run_query(env, handle, statement_bytes, params_bytes, is_sql, in_transaction);
}

JNIEXPORT void JNICALL
Java_ai_hawdb_Native_beginTransaction(JNIEnv *env, jclass clazz, jlong handle) {
    (void)clazz;
    struct HawdbBuffer error = {0};
    if (!hawdb_begin_transaction(as_handle(handle), &error)) {
        throw_native_error(env, &error);
        return;
    }
    hawdb_buffer_free(&error);
}

JNIEXPORT jbyteArray JNICALL
Java_ai_hawdb_Native_commitTransaction(JNIEnv *env, jclass clazz, jlong handle) {
    (void)clazz;
    struct HawdbBuffer result = {0};
    struct HawdbBuffer error = {0};
    if (!hawdb_commit_transaction(as_handle(handle), &result, &error)) {
        hawdb_buffer_free(&result);
        throw_native_error(env, &error);
        return NULL;
    }
    hawdb_buffer_free(&error);
    return buffer_to_jbytes(env, &result);
}

JNIEXPORT void JNICALL
Java_ai_hawdb_Native_rollbackTransaction(JNIEnv *env, jclass clazz, jlong handle) {
    (void)clazz;
    struct HawdbBuffer error = {0};
    if (!hawdb_rollback_transaction(as_handle(handle), &error)) {
        throw_native_error(env, &error);
        return;
    }
    hawdb_buffer_free(&error);
}

JNIEXPORT jbyteArray JNICALL
Java_ai_hawdb_Native_backup(JNIEnv *env, jclass clazz, jlong handle, jbyteArray dest_bytes) {
    (void)clazz;
    HawdbJniBytes dest = {0};
    if (!copy_bytes(env, dest_bytes, &dest)) {
        return NULL;
    }
    struct HawdbBuffer report = {0};
    struct HawdbBuffer error = {0};
    bool ok = hawdb_backup(as_handle(handle), dest.ptr, dest.len, &report, &error);
    release_bytes(&dest);
    if (!ok) {
        hawdb_buffer_free(&report);
        throw_native_error(env, &error);
        return NULL;
    }
    hawdb_buffer_free(&error);
    return buffer_to_jbytes(env, &report);
}

JNIEXPORT jbyteArray JNICALL
Java_ai_hawdb_Native_restore(JNIEnv *env, jclass clazz, jbyteArray src_bytes, jbyteArray dest_bytes) {
    (void)clazz;
    HawdbJniBytes src = {0};
    HawdbJniBytes dest = {0};
    if (!copy_bytes(env, src_bytes, &src)) {
        return NULL;
    }
    if (!copy_bytes(env, dest_bytes, &dest)) {
        release_bytes(&src);
        return NULL;
    }
    struct HawdbBuffer report = {0};
    struct HawdbBuffer error = {0};
    bool ok = hawdb_restore(src.ptr, src.len, dest.ptr, dest.len, &report, &error);
    release_bytes(&dest);
    release_bytes(&src);
    if (!ok) {
        hawdb_buffer_free(&report);
        throw_native_error(env, &error);
        return NULL;
    }
    hawdb_buffer_free(&error);
    return buffer_to_jbytes(env, &report);
}

JNIEXPORT jbyteArray JNICALL
Java_ai_hawdb_Native_scrub(JNIEnv *env, jclass clazz, jlong handle) {
    (void)clazz;
    struct HawdbBuffer report = {0};
    struct HawdbBuffer error = {0};
    if (!hawdb_scrub(as_handle(handle), &report, &error)) {
        hawdb_buffer_free(&report);
        throw_native_error(env, &error);
        return NULL;
    }
    hawdb_buffer_free(&error);
    return buffer_to_jbytes(env, &report);
}

JNIEXPORT jbyteArray JNICALL
Java_ai_hawdb_Native_exportDump(JNIEnv *env, jclass clazz, jlong handle, jbyteArray dest_bytes) {
    (void)clazz;
    HawdbJniBytes dest = {0};
    if (!copy_bytes(env, dest_bytes, &dest)) {
        return NULL;
    }
    struct HawdbBuffer report = {0};
    struct HawdbBuffer error = {0};
    bool ok = hawdb_export(as_handle(handle), dest.ptr, dest.len, &report, &error);
    release_bytes(&dest);
    if (!ok) {
        hawdb_buffer_free(&report);
        throw_native_error(env, &error);
        return NULL;
    }
    hawdb_buffer_free(&error);
    return buffer_to_jbytes(env, &report);
}

JNIEXPORT jbyteArray JNICALL
Java_ai_hawdb_Native_importDump(JNIEnv *env, jclass clazz, jbyteArray src_bytes, jbyteArray dest_bytes) {
    (void)clazz;
    HawdbJniBytes src = {0};
    HawdbJniBytes dest = {0};
    if (!copy_bytes(env, src_bytes, &src)) {
        return NULL;
    }
    if (!copy_bytes(env, dest_bytes, &dest)) {
        release_bytes(&src);
        return NULL;
    }
    struct HawdbBuffer report = {0};
    struct HawdbBuffer error = {0};
    bool ok = hawdb_import(src.ptr, src.len, dest.ptr, dest.len, &report, &error);
    release_bytes(&dest);
    release_bytes(&src);
    if (!ok) {
        hawdb_buffer_free(&report);
        throw_native_error(env, &error);
        return NULL;
    }
    hawdb_buffer_free(&error);
    return buffer_to_jbytes(env, &report);
}

JNIEXPORT jbyteArray JNICALL
Java_ai_hawdb_Native_verifyDump(JNIEnv *env, jclass clazz, jbyteArray path_bytes) {
    (void)clazz;
    HawdbJniBytes path = {0};
    if (!copy_bytes(env, path_bytes, &path)) {
        return NULL;
    }
    struct HawdbBuffer report = {0};
    struct HawdbBuffer error = {0};
    bool ok = hawdb_verify_dump(path.ptr, path.len, &report, &error);
    release_bytes(&path);
    if (!ok) {
        hawdb_buffer_free(&report);
        throw_native_error(env, &error);
        return NULL;
    }
    hawdb_buffer_free(&error);
    return buffer_to_jbytes(env, &report);
}

JNIEXPORT void JNICALL
Java_ai_hawdb_Native_confirmDumpPublication(JNIEnv *env, jclass clazz, jbyteArray path_bytes) {
    (void)clazz;
    HawdbJniBytes path = {0};
    if (!copy_bytes(env, path_bytes, &path)) {
        return;
    }
    struct HawdbBuffer error = {0};
    bool ok = hawdb_confirm_dump_publication(path.ptr, path.len, &error);
    release_bytes(&path);
    if (!ok) {
        throw_native_error(env, &error);
        return;
    }
    hawdb_buffer_free(&error);
}
