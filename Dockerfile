FROM maven:3.9.9-eclipse-temurin-17

WORKDIR /app

COPY pom.xml ./
RUN mvn -B dependency:go-offline

COPY src ./src
COPY README.md ./README.md

CMD ["mvn", "-B", "clean", "test", "exec:java"]
