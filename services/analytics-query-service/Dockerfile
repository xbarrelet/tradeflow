FROM eclipse-temurin:25-jre-alpine

WORKDIR /app

COPY build/libs/analytics-query-service-*-all.jar app.jar

EXPOSE 8083 8081

ENV JAVA_OPTS="-Xms256m -Xmx512m -XX:+UseG1GC"

ENTRYPOINT ["sh", "-c", "java $JAVA_OPTS -jar app.jar"]
