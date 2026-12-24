FROM eclipse-temurin:21-jdk AS build
WORKDIR /app
COPY .mvn .mvn
COPY mvnw pom.xml ./
RUN ./mvnw dependency:go-offline -q
COPY src src
RUN ./mvnw package -DskipTests -q

FROM eclipse-temurin:21-jre
# Run as an unprivileged user; it owns the folder where Kafka Streams keeps its state, so a new
# volume mounted there starts out writable for it.
RUN groupadd --system ledgeflow \
    && useradd --system --gid ledgeflow --no-create-home --shell /usr/sbin/nologin ledgeflow \
    && mkdir -p /var/lib/ledgeflow/kafka-streams \
    && chown -R ledgeflow:ledgeflow /var/lib/ledgeflow
WORKDIR /app
COPY --from=build /app/target/*.jar app.jar
USER ledgeflow
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "app.jar"]
