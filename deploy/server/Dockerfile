FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /build
COPY pom.xml LICENSE ./
COPY src ./src
RUN mvn -B -ntp -DskipTests package

# The release packaging script uses this runtime stage with its prebuilt app.jar.
FROM eclipse-temurin:17-jre-jammy
RUN groupadd --gid 10001 flinkdebug \
    && useradd --uid 10001 --gid 10001 --no-create-home --home-dir /data flinkdebug \
    && mkdir -p /opt/app /data/tmp \
    && chown -R 10001:10001 /data
WORKDIR /opt/app
COPY --from=build /build/target/*-desktop.jar /opt/app/app.jar
USER 10001:10001
EXPOSE 8080
ENTRYPOINT ["java", "-Xmx1024m", "-Djava.awt.headless=true", "-Djava.io.tmpdir=/data/tmp", "-jar", "/opt/app/app.jar"]
CMD ["--server", "--bind", "0.0.0.0", "--port", "8080", "--work-dir", "/data"]
