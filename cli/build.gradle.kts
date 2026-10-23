plugins {
    java
    application
}

group = "com.distkv"
version = "1.0-SNAPSHOT"

application {
    mainClass.set("com.distkv.cli.Cli")
}

repositories {
    mavenCentral()
}

dependencies {
    implementation(project(":client"))
    implementation(project(":common"))
    testImplementation(platform("org.junit:junit-bom:6.0.0"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.test {
    useJUnitPlatform()
}