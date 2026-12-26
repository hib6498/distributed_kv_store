plugins {
    java
    application
}

group = "com.distkv"
version = "1.0-SNAPSHOT"

java {
    toolchain {
        languageVersion.set(JavaLanguageVersion.of(21))
    }
}

repositories {
    mavenCentral()
}

dependencies {
    implementation(project(":common"))
    implementation(project(":network"))
    implementation("io.netty:netty-all:4.1.100.Final")
    implementation("org.hdrhistogram:HdrHistogram:2.2.2")
}

application {
    mainClass.set("com.distkv.bench.LoadGenerator")
}
