FROM eclipse-temurin:17-jre-jammy

WORKDIR /app

RUN useradd --create-home --uid 10001 sentinel

COPY --chown=sentinel:sentinel target/sentinel-converter-1.0.0-SNAPSHOT-exec.jar /app/app.jar
COPY --chown=sentinel:sentinel config /app/config
COPY --chown=sentinel:sentinel data /app/data

RUN mkdir -p /app/out && chown sentinel:sentinel /app/out

USER sentinel

ENTRYPOINT ["java", "-jar", "/app/app.jar"]
CMD ["convert"]
