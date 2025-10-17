plugins {
    id("io.micronaut.library")
}

dependencies {
    implementation("io.micronaut:micronaut-jackson-databind")
    implementation("jakarta.validation:jakarta.validation-api")
    implementation("io.micronaut.serde:micronaut-serde-jackson")
    annotationProcessor("io.micronaut.serde:micronaut-serde-processor")
}
