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

dependencies {
    implementation(project(":common:kafka-serialization"))

    annotationProcessor("io.micronaut:micronaut-http-validation")
    annotationProcessor("io.micronaut.serde:micronaut-serde-processor")
    annotationProcessor("io.micronaut.tracing:micronaut-tracing-opentelemetry-annotation")
    annotationProcessor("io.micronaut.validation:micronaut-validation-processor")
    implementation("io.micrometer:context-propagation")
    implementation("io.micronaut:micronaut-management")
    implementation("io.micronaut:micronaut-retry")
    implementation("io.micronaut.kafka:micronaut-kafka")
    implementation("io.projectreactor.kafka:reactor-kafka")
    implementation("io.micronaut.micrometer:micronaut-micrometer-core")
    implementation("io.micronaut.micrometer:micronaut-micrometer-registry-prometheus")
    implementation("io.micronaut.reactor:micronaut-reactor")
    implementation("io.micronaut.serde:micronaut-serde-jackson")
    implementation("io.micronaut.tracing:micronaut-tracing-opentelemetry-http")
    implementation("io.micronaut.validation:micronaut-validation")
    implementation("io.opentelemetry:opentelemetry-exporter-otlp")
    implementation("jakarta.validation:jakarta.validation-api")
    implementation("io.micronaut:micronaut-http-client")
    implementation("io.projectreactor.netty:reactor-netty-http")
    implementation("org.apache.avro:avro:1.11.3")

    // ClickHouse client
    implementation("com.clickhouse:clickhouse-http-client:0.9.2")
    implementation("com.clickhouse:clickhouse-client:0.9.2")
    implementation("org.apache.httpcomponents.core5:httpcore5:5.2.5")
    implementation("org.apache.httpcomponents.client5:httpclient5:5.3.1")

    // Redis for caching and sliding windows
    implementation("io.micronaut.redis:micronaut-redis-lettuce")

    // Resilience4j for circuit breaker
    implementation("io.github.resilience4j:resilience4j-micronaut:2.3.0")
    implementation("io.github.resilience4j:resilience4j-circuitbreaker:2.3.0")
    implementation("io.github.resilience4j:resilience4j-reactor:2.3.0")

    runtimeOnly("ch.qos.logback:logback-classic")
    implementation("net.logstash.logback:logstash-logback-encoder:7.4")

    testImplementation("io.micronaut:micronaut-http-client")
    testImplementation("io.micronaut.test:micronaut-test-junit5")
    testImplementation("org.testcontainers:testcontainers")
    testImplementation("org.testcontainers:kafka")
    testImplementation("org.testcontainers:clickhouse")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}


application {
    mainClass = "ch.xavier.tradeflow.processor.Application"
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
        annotations("ch.xavier.tradeflow.processor.*")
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
        "-t", "localhost:5000/tradeflow/trade-processor:latest",
        "-t", "localhost:5000/tradeflow/trade-processor:${version}",
        "-f", "Dockerfile",
        "."
    )
}

tasks.register<Exec>("pushDockerImageLatest") {
    dependsOn("buildDockerImage")
    commandLine("docker", "push", "localhost:5000/tradeflow/trade-processor:latest")
}

tasks.register<Exec>("pushDockerImageVersion") {
    dependsOn("pushDockerImageLatest")
    commandLine("docker", "push", "localhost:5000/tradeflow/trade-processor:${version}")
}

// Native image Docker build (slower, for production)
tasks.register<Exec>("buildNative") {
    workingDir(projectDir.parentFile.parentFile)
    commandLine(
        "docker", "build",
        "-t", "localhost:5000/tradeflow/trade-processor:latest-native",
        "-t", "localhost:5000/tradeflow/trade-processor:${version}-native",
        "-f", "services/trade-processor/Dockerfile.native",
        "."
    )
}

tasks.register<Exec>("pushDockerImageNativeLatest") {
    dependsOn("buildNative")
    commandLine("docker", "push", "localhost:5000/tradeflow/trade-processor:latest-native")
}

tasks.register<Exec>("pushDockerImageNativeVersion") {
    dependsOn("pushDockerImageNativeLatest")
    commandLine("docker", "push", "localhost:5000/tradeflow/trade-processor:${version}-native")
}

tasks.named<Test>("test") {
    jvmArgs("-XX:+UnlockExperimentalVMOptions", "-XX:-UseJVMCICompiler")
    jvmArgs("-Xshare:off")
}

tasks.named("build") {
    finalizedBy("pushDockerImageVersion")
}
