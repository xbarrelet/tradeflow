plugins {
    java
    id("io.micronaut.application") version "4.5.5" apply false
    id("io.micronaut.library") version "4.5.5" apply false
    id("com.gradleup.shadow") version "8.3.9" apply false
    id("io.micronaut.test-resources") version "4.5.5" apply false
    id("io.micronaut.aot") version "4.5.5" apply false
    id("com.github.davidmc24.gradle.plugin.avro") version "1.9.1" apply false
}

group = "ch.xavier.tradeflow"
version = "0.1.0-SNAPSHOT"

subprojects {
    repositories {
        mavenCentral()
        maven {
            url = uri("https://packages.confluent.io/maven/")
        }
    }

    apply(plugin = "java")

    java {
        sourceCompatibility = JavaVersion.VERSION_25
        targetCompatibility = JavaVersion.VERSION_25
    }

    tasks.withType<Test> {
        useJUnitPlatform()
    }
}
