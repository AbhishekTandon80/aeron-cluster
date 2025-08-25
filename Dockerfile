FROM eclipse-temurin:17-jre

ARG VERSION=1.48.0

WORKDIR /app

# Copy JARs
COPY ./target/aeron-cluster-1.0-SNAPSHOT.jar ./aeron-cluster-1.0-SNAPSHOT.jar
ADD ./target/aeron-cluster-shaded.tar.gz ./aeron-cluster-shaded.tar.gz

COPY entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh
EXPOSE 8080
ENTRYPOINT ["/entrypoint.sh"]

