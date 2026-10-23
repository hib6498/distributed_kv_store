plugins {
    application
}

java {
    toolchain {
        languageVersion.set(JavaLanguageVersion.of(17))
    }
}

dependencies {
    implementation(project(":common"))
    implementation(project(":client"))
}

application {
    mainClass.set("com.distkv.cli.Cli")
}

// So that `./gradlew :cli:run` can read what you type.
tasks.named<JavaExec>("run") {
    standardInput = System.`in`
}
