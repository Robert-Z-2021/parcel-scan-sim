plugins {
    kotlin("jvm") version "2.1.20"
    application
}
repositories { mavenCentral() }
dependencies {
    implementation("org.apache.kafka:kafka-clients:4.4.0")
    implementation("org.slf4j:slf4j-simple:2.0.16")
}
kotlin { jvmToolchain(21) }
application { mainClass.set("ScannerMainKt") }
