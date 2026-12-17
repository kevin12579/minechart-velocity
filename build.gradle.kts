// 마인차트 플러그인 — Velocity 프록시용. 접속 기록 · 신호 · 추천 전달 확인만 한다(보상은 백엔드 서버의 보상 플러그인이 준다).
// 마인차트와는 HTTP 로만 말한다 — 이 폴더만 떼어 공개 저장소(minechart-velocity)로 낸다.
plugins {
    java
}

group = "gg.minechart"
version = "1.0.0"

repositories {
    mavenCentral()
    maven("https://repo.papermc.io/repository/maven-public/")
}

dependencies {
    // 프록시가 주는 것이라 jar 에 넣지 않는다(Gson · Adventure · Guice 도 여기에 딸려 온다).
    compileOnly("com.velocitypowered:velocity-api:3.3.0-SNAPSHOT")
}

tasks.withType<JavaCompile> {
    options.encoding = "UTF-8"
    options.release.set(17) // Velocity 3.3 이상은 Java 17 로 돈다
}

tasks.processResources {
    filteringCharset = "UTF-8"
    inputs.property("version", project.version)
    filesMatching("velocity-plugin.json") { expand("version" to project.version) }
}

tasks.jar {
    archiveBaseName.set("Minechart-Velocity")
}
