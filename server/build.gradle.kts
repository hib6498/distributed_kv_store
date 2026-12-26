plugins {
    java
    application
}

group = "com.distkv"
version = "1.0-SNAPSHOT"

application {
    mainClass.set("com.distkv.server.Main")
}

repositories {
    mavenCentral()
}


dependencies {
    implementation(project(":common"))
    implementation(project(":core"))
    implementation(project(":persistence"))
    implementation(project(":network"))
    testImplementation(platform("org.junit:junit-bom:6.0.0"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.test {
    useJUnitPlatform()
}