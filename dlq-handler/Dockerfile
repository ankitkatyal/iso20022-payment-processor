FROM eclipse-temurin:17-jre-alpine
WORKDIR /app
COPY target/dlq-handler-1.0.0-SNAPSHOT.jar app.jar
ENTRYPOINT ["java", "-jar", "app.jar"]
