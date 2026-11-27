# Harness image: mock partner endpoints (default command) plus the generator, load
# script and checker, usable via `docker compose run --rm harness node <script>.js`.
# Zero npm dependencies (e2e-local.js, which needs `pg`, is for running without Docker).
FROM node:24-alpine
WORKDIR /harness
COPY *.js ./
RUN mkdir -p out && chown node:node out
USER node
EXPOSE 9090
CMD ["node", "mock-partner.js"]
