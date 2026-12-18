# Runtime image for one service. Build the jars first (./gradlew bootJar), then:
#   docker build -f docker/Dockerfile --build-arg MODULE=ingest-service -t market-data/ingest-service .
FROM eclipse-temurin:21-jre-alpine AS extract
ARG MODULE
WORKDIR /build
COPY ${MODULE}/build/libs/${MODULE}-*.jar app.jar
RUN java -Djarmode=tools -jar app.jar extract --layers --launcher --destination extracted

FROM eclipse-temurin:21-jre-alpine
RUN addgroup -S -g 10001 app && adduser -S -u 10001 -G app app
USER app
WORKDIR /app
# Least to most frequently changing, so code changes only rebuild the last layer.
COPY --from=extract /build/extracted/dependencies/ ./
COPY --from=extract /build/extracted/spring-boot-loader/ ./
COPY --from=extract /build/extracted/snapshot-dependencies/ ./
COPY --from=extract /build/extracted/application/ ./
ENV JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=75"
ENTRYPOINT ["java", "org.springframework.boot.loader.launch.JarLauncher"]
