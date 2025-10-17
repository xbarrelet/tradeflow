plugins {
    id("io.micronaut.application")
    id("com.gradleup.shadow")
    id("io.micronaut.test-resources")
    id("io.micronaut.aot")
}

version = "0.1.0-SNAPSHOT"
group = "ch.xavier.tradeflow"

repositories {
    mavenCentral()
}

configurations.all {
    resolutionStrategy {
        force("org.apache.kafka:kafka-clients:3.9.1")
        force("org.apache.kafka:kafka-streams:3.9.1")
    }
}

dependencies {
    // Common models shared across services
    implementation(project(":common:models"))
    implementation(project(":common:kafka-serialization"))

    // Micronaut core
    annotationProcessor("io.micronaut:micronaut-http-validation")
    annotationProcessor("io.micronaut.serde:micronaut-serde-processor")
    annotationProcessor("io.micronaut.validation:micronaut-validation-processor")
    implementation("io.micronaut:micronaut-management")
    implementation("io.micronaut.serde:micronaut-serde-jackson")
    implementation("io.micronaut.validation:micronaut-validation")
    implementation("jakarta.validation:jakarta.validation-api")

    // Reactor for health indicators
    implementation("io.micronaut.reactor:micronaut-reactor")
    implementation("io.projectreactor:reactor-core")

    // Jackson for JSON serialization
    implementation("com.fasterxml.jackson.core:jackson-databind")
    implementation("com.fasterxml.jackson.datatype:jackson-datatype-jsr310")

    // Kafka Streams
    implementation("org.apache.kafka:kafka-streams:3.9.1")
    implementation("org.apache.kafka:kafka-clients:3.9.1")

    // Micrometer for Prometheus metrics
    implementation("io.micronaut.micrometer:micronaut-micrometer-core")
    implementation("io.micronaut.micrometer:micronaut-micrometer-registry-prometheus")
    implementation("io.micrometer:context-propagation")

    // Logging
    runtimeOnly("ch.qos.logback:logback-classic")
    implementation("net.logstash.logback:logstash-logback-encoder:7.4")

    // Testing
    testImplementation("io.micronaut.test:micronaut-test-junit5")
    testImplementation("org.apache.kafka:kafka-streams-test-utils:3.9.1")
    testImplementation("org.testcontainers:testcontainers")
    testImplementation("org.testcontainers:kafka")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

application {
    mainClass = "ch.xavier.tradeflow.aggregation.Application"
}

java {
    sourceCompatibility = JavaVersion.VERSION_25
    targetCompatibility = JavaVersion.VERSION_25
}

graalvmNative.toolchainDetection = false

micronaut {
    runtime("netty")
    testRuntime("junit5")
    processing {
        incremental(true)
        annotations("ch.xavier.tradeflow.aggregation.*")
    }
    testResources {
        sharedServer = true
    }
    aot {
        optimizeServiceLoading = false
        convertYamlToJava = false
        precomputeOperations = true
        cacheEnvironment = false
        optimizeClassLoading = true
        deduceEnvironment = true
        optimizeNetty = true
        replaceLogbackXml = true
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
        "-t", "localhost:5000/tradeflow/aggregation-service:latest",
        "-t", "localhost:5000/tradeflow/aggregation-service:${version}",
        "-f", "Dockerfile",
        "."
    )
}

tasks.register<Exec>("pushDockerImageLatest") {
    dependsOn("buildDockerImage")
    commandLine("docker", "push", "localhost:5000/tradeflow/aggregation-service:latest")
}

tasks.register<Exec>("pushDockerImageVersion") {
    dependsOn("pushDockerImageLatest")
    commandLine("docker", "push", "localhost:5000/tradeflow/aggregation-service:${version}")
}

// Native image Docker build (slower, for production)
tasks.register<Exec>("buildNative") {
    workingDir(projectDir.parentFile.parentFile)
    commandLine(
        "docker", "build",
        "-t", "localhost:5000/tradeflow/aggregation-service:latest-native",
        "-t", "localhost:5000/tradeflow/aggregation-service:${version}-native",
        "-f", "services/aggregation-service/Dockerfile.native",
        "."
    )
}

tasks.register<Exec>("pushDockerImageNativeLatest") {
    dependsOn("buildNative")
    commandLine("docker", "push", "localhost:5000/tradeflow/aggregation-service:latest-native")
}

tasks.register<Exec>("pushDockerImageNativeVersion") {
    dependsOn("pushDockerImageNativeLatest")
    commandLine("docker", "push", "localhost:5000/tradeflow/aggregation-service:${version}-native")
}

tasks.named<Test>("test") {
    jvmArgs("-XX:+UnlockExperimentalVMOptions", "-XX:-UseJVMCICompiler")
    jvmArgs("-Xshare:off")
}

tasks.named("build") {
    finalizedBy("pushDockerImageVersion")
}
