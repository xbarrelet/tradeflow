FROM eclipse-temurin:25-jre

WORKDIR /app

COPY build/libs/*-all.jar app.jar

EXPOSE 8080 8081

ENV JAVA_OPTS="-Xms512m -Xmx1024m -XX:+UseG1GC"

ENTRYPOINT ["sh", "-c", "java $JAVA_OPTS -jar app.jar"]
