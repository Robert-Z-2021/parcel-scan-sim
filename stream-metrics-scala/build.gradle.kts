plugins {
    scala
    application
}
repositories { mavenCentral() }
dependencies {
    implementation("org.scala-lang:scala-library:2.13.16")
    implementation("org.apache.kafka:kafka-streams:4.4.0")
    implementation("org.slf4j:slf4j-simple:2.0.16")
}
java { toolchain { languageVersion.set(JavaLanguageVersion.of(21)) } }
application { mainClass.set("StreamMetricsMain") }
