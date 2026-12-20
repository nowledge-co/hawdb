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

plugins {
    id("com.android.library") version "8.7.2"
    id("org.jetbrains.kotlin.android") version "2.0.21"
}

val ffiCargoToml = rootProject.projectDir.resolve("../ffi/Cargo.toml")
val ffiVersion = ffiCargoToml.readLines()
    .dropWhile { it.trim() != "[package]" }
    .drop(1)
    .takeWhile { !it.trimStart().startsWith("[") }
    .firstNotNullOfOrNull { line ->
        Regex("""^\s*version\s*=\s*"([^"]+)"\s*$""").matchEntire(line)?.groupValues?.get(1)
    }
    ?: error("Could not read [package].version from ${ffiCargoToml.path}")

group = "ai.hawdb"
version = ffiVersion

android {
    namespace = "ai.hawdb.android"
    compileSdk = 35
    ndkVersion = "28.2.13676358"

    defaultConfig {
        minSdk = 26
        testInstrumentationRunner = "androidx.test.runner.AndroidJUnitRunner"
        consumerProguardFiles("consumer-rules.pro")
    }

    compileOptions {
        sourceCompatibility = JavaVersion.VERSION_17
        targetCompatibility = JavaVersion.VERSION_17
    }

    kotlinOptions {
        jvmTarget = "17"
    }

    buildFeatures {
        buildConfig = false
    }

    testOptions {
        unitTests.all {
            val hostNativeDir = rootProject.projectDir
                .resolve("../../target/android/host")
                .canonicalPath
            it.systemProperty("java.library.path", hostNativeDir)
        }
    }
}

dependencies {
    testImplementation("junit:junit:4.13.2")
    androidTestImplementation("androidx.test:runner:1.6.2")
    androidTestImplementation("androidx.test:core:1.6.1")
    androidTestImplementation("androidx.test.ext:junit:1.2.1")
}
