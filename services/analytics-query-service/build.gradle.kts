plugins {
    id("io.micronaut.application") version "4.5.5"
    id("com.gradleup.shadow")
    id("io.micronaut.aot") version "4.5.5"
}

version = "0.1.0-SNAPSHOT"
group = "ch.xavier.tradeflow"

repositories {
    mavenCentral()
}

dependencies {
    // Micronaut core
    annotationProcessor("io.micronaut:micronaut-http-validation")
    annotationProcessor("io.micronaut.serde:micronaut-serde-processor")
    annotationProcessor("io.micronaut.openapi:micronaut-openapi")

    implementation("io.micronaut:micronaut-http-client")
    implementation("io.micronaut:micronaut-jackson-databind")
    implementation("io.micronaut.serde:micronaut-serde-jackson")
    implementation("io.micronaut.reactor:micronaut-reactor")
    implementation("io.micronaut.reactor:micronaut-reactor-http-client")

    // Validation
    implementation("io.micronaut.validation:micronaut-validation")
    implementation("jakarta.validation:jakarta.validation-api")

    // OpenAPI / Swagger
    implementation("io.swagger.core.v3:swagger-annotations")

    // ClickHouse client (HTTP-based reactive client)
    implementation("com.clickhouse:clickhouse-http-client:0.9.2")
    implementation("com.clickhouse:clickhouse-client:0.9.2")

    // Metrics and health
    implementation("io.micronaut:micronaut-management")
    implementation("io.micronaut.micrometer:micronaut-micrometer-core")
    implementation("io.micronaut.micrometer:micronaut-micrometer-registry-prometheus")
    runtimeOnly("ch.qos.logback:logback-classic")
    runtimeOnly("org.yaml:snakeyaml")

    // Test
    testImplementation("io.micronaut:micronaut-http-client")
    testImplementation("io.micronaut.test:micronaut-test-junit5")
    testImplementation("org.junit.jupiter:junit-jupiter-api")
    testRuntimeOnly("org.junit.jupiter:junit-jupiter-engine")
}

application {
    mainClass = "ch.xavier.tradeflow.analytics.Application"
}

java {
    sourceCompatibility = JavaVersion.VERSION_25
    targetCompatibility = JavaVersion.VERSION_25
}

micronaut {
    runtime("netty")
    testRuntime("junit5")
    processing {
        incremental(true)
        annotations("ch.xavier.tradeflow.analytics.*")
    }
    aot {
        optimizeServiceLoading = true
        convertYamlToJava = true
        precomputeOperations = true
        cacheEnvironment = true
        optimizeClassLoading = true
        deduceEnvironment = true
        optimizeNetty = true
    }
}

tasks.named<io.micronaut.gradle.docker.NativeImageDockerfile>("dockerfileNative") {
    jdkVersion = "25"
}

// Fast JVM Docker build (default)
tasks.register<Exec>("buildDockerImage") {
    dependsOn("shadowJar")
    workingDir(projectDir)
    commandLine(
        "docker", "build",
        "-t", "localhost:5000/tradeflow/analytics-query-service:latest",
        "-t", "localhost:5000/tradeflow/analytics-query-service:${version}",
        "-f", "Dockerfile",
        "."
    )
}

tasks.register<Exec>("pushDockerImageLatest") {
    dependsOn("buildDockerImage")
    commandLine("docker", "push", "localhost:5000/tradeflow/analytics-query-service:latest")
}

tasks.register<Exec>("pushDockerImageVersion") {
    dependsOn("pushDockerImageLatest")
    commandLine("docker", "push", "localhost:5000/tradeflow/analytics-query-service:${version}")
}

// Native image Docker build (slower, for production)
tasks.register<Exec>("buildNative") {
    workingDir(projectDir.parentFile.parentFile)
    commandLine(
        "docker", "build",
        "-t", "localhost:5000/tradeflow/analytics-query-service:latest-native",
        "-t", "localhost:5000/tradeflow/analytics-query-service:${version}-native",
        "-f", "services/analytics-query-service/Dockerfile.native",
        "."
    )
}

tasks.register<Exec>("pushDockerImageNativeLatest") {
    dependsOn("buildNative")
    commandLine("docker", "push", "localhost:5000/tradeflow/analytics-query-service:latest-native")
}

tasks.register<Exec>("pushDockerImageNativeVersion") {
    dependsOn("pushDockerImageNativeLatest")
    commandLine("docker", "push", "localhost:5000/tradeflow/analytics-query-service:${version}-native")
}
