ARG IMAGE_TAG_JRE=repository.javaguru.team:5061/bellsoft/liberica-runtime-container:jre-25-slim-musl

FROM ${IMAGE_TAG_JRE} AS layers
WORKDIR /layers
COPY target/*.jar app.jar
RUN java -Djarmode=layertools -jar app.jar extract

FROM ${IMAGE_TAG_JRE}
WORKDIR /app
RUN adduser -D -H test-user
USER test-user
COPY --from=layers /layers/dependencies .
COPY --from=layers /layers/snapshot-dependencies .
COPY --from=layers /layers/spring-boot-loader .
COPY --from=layers /layers/application .
ENTRYPOINT ["java", "org.springframework.boot.loader.launch.JarLauncher"]