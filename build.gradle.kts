plugins {
    `java-library`
    `maven-publish`
    signing
    alias(libs.plugins.nmcp)
    alias(libs.plugins.nmcp.aggregation)
}

group = "me.xkyrell"
version = "1.0"

repositories {
    mavenCentral()
}

dependencies {
    compileOnly(libs.jetbrains.annotations)

    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.bundles.junit)
    testRuntimeOnly(libs.junit.launcher)
}

tasks {
    compileJava {
        options.encoding = Charsets.UTF_8.name()
    }

    test {
        useJUnitPlatform()
    }

    wrapper {
        distributionType = Wrapper.DistributionType.ALL
    }
}

java {
    toolchain {
        languageVersion.set(JavaLanguageVersion.of(17))
    }

    withSourcesJar()
    withJavadocJar()
}

signing {
    sign(publishing.publications)
    useGpgCmd()
}

publishing {
    publications.create<MavenPublication>("mavenJava") {
        artifactId = "batcher"

        from(components["java"])
        pom {
            name.set("ksBatcher")
            description.set("A flexible library for asynchronous batch loading, request deduplication and caching.")
            url.set("https://github.com/Xkyrell/ksBatcher")

            scm {
                url.set("https://github.com/Xkyrell/ksBatcher")
                connection.set("scm:git:https://github.com/Xkyrell/ksBatcher.git")
                developerConnection.set("scm:git:ssh://git@github.com/Xkyrell/ksBatcher.git")
            }

            licenses {
                license {
                    name.set("MIT License")
                    url.set("https://opensource.org/license/mit")
                }
            }

            developers {
                developer {
                    id.set("xkyrell")
                    name.set("Xkyrell")
                }
            }
        }
    }
}

dependencies {
    nmcpAggregation(project)
}

nmcpAggregation {
    centralPortal {
        username = System.getenv("mavenCentralUsername")
        password = System.getenv("mavenCentralPassword")
        publishingType = "USER_MANAGED"
        publicationName = "ksBatcher:$version"
    }
}