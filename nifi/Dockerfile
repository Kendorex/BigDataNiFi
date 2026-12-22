FROM apache/nifi:1.28.0
USER root
RUN mkdir -p /opt/nifi/nifi-current/drivers /opt/nifi/nifi-current/failures /opt/nifi/nifi-current/state \
    && curl -fsSL https://repo.maven.apache.org/maven2/org/postgresql/postgresql/42.7.5/postgresql-42.7.5.jar \
       -o /opt/nifi/nifi-current/drivers/postgresql.jar \
    && chown -R nifi:nifi /opt/nifi/nifi-current/drivers /opt/nifi/nifi-current/failures /opt/nifi/nifi-current/state
USER nifi
