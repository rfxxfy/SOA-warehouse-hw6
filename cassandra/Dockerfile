FROM cassandra:4.1

COPY migrations/ /migrations/
COPY init.sh /init.sh
RUN chmod +x /init.sh

ENTRYPOINT ["/init.sh"]
