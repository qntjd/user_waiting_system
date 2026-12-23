# 1단계: 빌드
FROM eclipse-temurin:17-jdk AS build
WORKDIR /workspace

# Windows에서 받은 gradlew의 줄바꿈(CRLF)이 리눅스에서 오류를 내므로 제거한다
COPY gradlew settings.gradle build.gradle ./
COPY gradle gradle
RUN sed -i 's/\r$//' gradlew && chmod +x gradlew

# 의존성을 먼저 받아서 소스만 바뀐 경우 이 층을 재사용한다
RUN ./gradlew --no-daemon dependencies > /dev/null 2>&1 || true

COPY src src
RUN ./gradlew --no-daemon bootJar -x test

# 2단계: 실행
FROM eclipse-temurin:17-jre
WORKDIR /app
COPY --from=build /workspace/build/libs/*-SNAPSHOT.jar app.jar
EXPOSE 9010
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
