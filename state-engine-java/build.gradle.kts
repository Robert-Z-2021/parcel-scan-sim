plugins {
    java
    application
}
repositories { mavenCentral() }
dependencies {
    implementation("org.apache.kafka:kafka-clients:4.4.0")
    implementation("org.slf4j:slf4j-simple:2.0.16")
}
java { toolchain { languageVersion.set(JavaLanguageVersion.of(21)) } }
application { mainClass.set("StateEngineMain") }
