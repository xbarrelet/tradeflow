FROM eclipse-temurin:25-jre-alpine

WORKDIR /app

# Copy the fat JAR
COPY build/libs/aggregation-service-*-all.jar app.jar

# Create state directory for Kafka Streams
RUN mkdir -p /tmp/kafka-streams && chmod -R 777 /tmp/kafka-streams

# Expose ports
EXPOSE 8080 8081

# Run the application
ENTRYPOINT ["java", "-jar", "app.jar"]
