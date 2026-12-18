# Debezium Connect with the Oracle JDBC driver (needed only for the oracle-cdc profile).
# Check whether your Debezium version already ships ojdbc in the Oracle connector directory;
# if it does, this extra jar is harmless but can be removed.
FROM quay.io/debezium/connect:3.0.0.Final
ARG OJDBC_VERSION=21.9.0.0
ADD --chown=kafka:kafka https://repo1.maven.org/maven2/com/oracle/database/jdbc/ojdbc11/${OJDBC_VERSION}/ojdbc11-${OJDBC_VERSION}.jar /kafka/connect/debezium-connector-oracle/
