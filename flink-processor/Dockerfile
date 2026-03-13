FROM maven:3.9-eclipse-temurin-8 AS build

WORKDIR /build
COPY pom.xml pom.xml
COPY src src
RUN mvn -B -DskipTests package

FROM openjdk:8u151-jdk-alpine3.7

# Install Bash
RUN apk add --no-cache bash libc6-compat

WORKDIR /
COPY wait-for-it.sh wait-for-it.sh
COPY --from=build /build/target/flink-kafka2postgres-1.0-SNAPSHOT-jar-with-dependencies.jar flink-processor.jar

# Wait for Zookeeper and Kafka to be available and run application
CMD ./wait-for-it.sh -s -t 30 $ZOOKEEPER_SERVER -- ./wait-for-it.sh -s -t 30 $KAFKA_SERVER -- java -Xmx512m -jar flink-processor.jar
