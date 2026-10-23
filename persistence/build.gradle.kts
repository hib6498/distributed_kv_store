plugins {
    id("java")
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
    implementation(project(":core"))

    testImplementation(platform("org.junit:junit-bom:6.0.0"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.test {
    useJUnitPlatform()
}

application {
    // Lets you run the crash-test harness directly:
    //   ./gradlew :persistence:run --args="/tmp/kv-crash-test"
    // For the repeated-kill bash script, build a runnable install instead:
    //   ./gradlew :persistence:installDist
    mainClass.set("com.distkv.persistence.harness.CrashTestHarness")
}
