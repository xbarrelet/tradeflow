plugins {
    id("io.micronaut.application")
    id("com.gradleup.shadow")
    id("io.micronaut.test-resources")
    id("io.micronaut.aot")
    id("antlr")
}

version = "0.1.0-SNAPSHOT"
group = "ch.xavier.tradeflow"

repositories {
    mavenCentral()
}

dependencies {
    // Common models
    implementation(project(":common:models"))
    implementation(project(":common:kafka-serialization"))

    // ANTLR 4 runtime
    antlr("org.antlr:antlr4:4.13.2")
    implementation("org.antlr:antlr4-runtime:4.13.2")

    // Micronaut core
    annotationProcessor("io.micronaut:micronaut-http-validation")
    annotationProcessor("io.micronaut.serde:micronaut-serde-processor")
    implementation("io.micronaut:micronaut-management")
    implementation("io.micronaut.serde:micronaut-serde-jackson")
    implementation("io.micronaut.validation:micronaut-validation")

    // Kafka
    implementation("io.micronaut.kafka:micronaut-kafka")
    implementation("io.projectreactor.kafka:reactor-kafka")

    // Redis
    implementation("io.micronaut.redis:micronaut-redis-lettuce")

    // ClickHouse
    implementation("com.clickhouse:clickhouse-http-client:0.9.2")
    implementation("com.clickhouse:clickhouse-client:0.9.2")

    // Reactor
    implementation("io.micronaut.reactor:micronaut-reactor")

    // Metrics
    implementation("io.micronaut.micrometer:micronaut-micrometer-core")
    implementation("io.micronaut.micrometer:micronaut-micrometer-registry-prometheus")

    // Logging
    runtimeOnly("ch.qos.logback:logback-classic")
    implementation("net.logstash.logback:logstash-logback-encoder:7.4")

    // Testing
    testImplementation("io.micronaut.test:micronaut-test-junit5")
    testImplementation("org.testcontainers:kafka")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

application {
    mainClass = "ch.xavier.tradeflow.risk.Application"
}

java {
    sourceCompatibility = JavaVersion.VERSION_25
    targetCompatibility = JavaVersion.VERSION_25
}

tasks.named<AntlrTask>("generateGrammarSource") {
    maxHeapSize = "64m"
    arguments = arguments + listOf("-visitor", "-long-messages", "-package", "ch.xavier.tradeflow.risk.dsl")
    outputDirectory = file("build/generated-src/antlr/main/ch/xavier/tradeflow/risk/dsl")
}

tasks.named("compileJava") {
    dependsOn("generateGrammarSource")
}

tasks.register<Exec>("buildDockerImage") {
    dependsOn("shadowJar")
    workingDir(projectDir)
    commandLine(
        "docker", "build",
        "-t", "localhost:5000/tradeflow/risk-engine:latest",
        "-t", "localhost:5000/tradeflow/risk-engine:${version}",
        "-f", "Dockerfile",
        "."
    )
}

tasks.register<Exec>("pushDockerImageLatest") {
    dependsOn("buildDockerImage")
    commandLine("docker", "push", "localhost:5000/tradeflow/risk-engine:latest")
}

tasks.register<Exec>("pushDockerImageVersion") {
    dependsOn("pushDockerImageLatest")
    commandLine("docker", "push", "localhost:5000/tradeflow/risk-engine:${version}")
}

// Native image Docker build (slower, for production)
tasks.register<Exec>("buildNative") {
    workingDir(projectDir.parentFile.parentFile)
    commandLine(
        "docker", "build",
        "-t", "localhost:5000/tradeflow/risk-engine:latest-native",
        "-t", "localhost:5000/tradeflow/risk-engine:${version}-native",
        "-f", "services/risk-engine/Dockerfile.native",
        "."
    )
}

tasks.register<Exec>("pushDockerImageNativeLatest") {
    dependsOn("buildNative")
    commandLine("docker", "push", "localhost:5000/tradeflow/risk-engine:latest-native")
}

tasks.register<Exec>("pushDockerImageNativeVersion") {
    dependsOn("pushDockerImageNativeLatest")
    commandLine("docker", "push", "localhost:5000/tradeflow/risk-engine:${version}-native")
}

graalvmNative.toolchainDetection = false

micronaut {
    runtime("netty")
    testRuntime("junit5")
    processing {
        incremental(true)
        annotations("ch.xavier.tradeflow.risk.*")
    }
    testResources {
        sharedServer = true
    }
    aot {
        optimizeServiceLoading = false
        convertYamlToJava = false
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

tasks.named<Test>("test") {
    jvmArgs("-XX:+UnlockExperimentalVMOptions", "-XX:-UseJVMCICompiler")
    jvmArgs("-Xshare:off")
}

tasks.named("build") {
    finalizedBy("pushDockerImageVersion")
}
