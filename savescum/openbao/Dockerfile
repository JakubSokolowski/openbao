FROM openbao/openbao:2.7.3

USER root
RUN mkdir -p /openbao/config /openbao/file \
  && printf '0123456789abcdef0123456789abcdef' > /openbao/config/unseal.key \
  && chmod 0600 /openbao/config/unseal.key
COPY server.hcl /openbao/config/server.hcl

ENTRYPOINT ["bao"]
CMD ["server", "-config=/openbao/config/server.hcl"]
