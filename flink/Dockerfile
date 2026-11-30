FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /build
COPY pom.xml .
RUN mvn -q -B dependency:go-offline
COPY src ./src
RUN mvn -q -B package -DskipTests

FROM flink:1.20.0-java17
COPY --from=build /build/target/feed-personalization.jar /opt/flink/usrlib/feed-personalization.jar
