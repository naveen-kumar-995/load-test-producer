FROM eclipse-temurin:21-jre

LABEL maintainer="Pinnacle"
LABEL application="kafka-load-test-producer"

WORKDIR /app

# Application JAR
COPY target/load-test-producer-1.0.0.jar /app/load-test-producer.jar

# Default admin port
EXPOSE 8087

# JVM configuration
ENV JAVA_OPTS="\
-XX:+UseG1GC \
-XX:MaxRAMPercentage=75 \
-XX:InitialRAMPercentage=25 \
-Dfile.encoding=UTF-8 \
"

ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar /app/load-test-producer.jar"]