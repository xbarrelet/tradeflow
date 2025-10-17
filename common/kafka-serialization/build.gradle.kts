plugins {
    id("io.micronaut.library")
    id("com.github.davidmc24.gradle.plugin.avro")
}

dependencies {
    api(project(":common:models"))
    implementation("io.micronaut.kafka:micronaut-kafka")
    implementation("io.micronaut.serde:micronaut-serde-jackson")

    // Avro and Schema Registry
    implementation("org.apache.avro:avro:1.12.0")
    implementation("io.confluent:kafka-avro-serializer:7.7.1")

    annotationProcessor("io.micronaut.serde:micronaut-serde-processor")
    testImplementation("io.micronaut.test:micronaut-test-junit5")
}

avro {
    fieldVisibility.set("PRIVATE")
}

micronaut {
    processing {
        incremental(true)
        annotations("ch.xavier.tradeflow.kafka.*")
    }
}
