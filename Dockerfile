FROM eclipse-temurin:21-jre@sha256:29a28010cbba870b62ada5c495c258393aef8476c9ba886059de4901024bbd6b
WORKDIR /app
COPY target/broker-session-service-1.0.0.jar app.jar
USER 10001:10001
EXPOSE 8443
ENTRYPOINT ["java","-jar","/app/app.jar"]
