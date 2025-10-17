FROM eclipse-temurin:25-jre-alpine

WORKDIR /app

COPY build/libs/*-all.jar app.jar
COPY rules/ rules/

EXPOSE 8084

ENTRYPOINT ["java", "-jar", "app.jar"]
