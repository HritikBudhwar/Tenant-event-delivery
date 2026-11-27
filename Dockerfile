# syntax=docker/dockerfile:1
# One image for every role (api | worker | migrate), chosen by the ROLE env var.

FROM node:24-alpine AS deps
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --omit=dev --no-audit --no-fund

FROM node:24-alpine
ENV NODE_ENV=production
WORKDIR /app
# Package managers aren't needed at runtime; removing them shrinks the CVE surface the CI scan checks.
RUN rm -rf /usr/local/lib/node_modules/npm /usr/local/lib/node_modules/corepack \
           /usr/local/bin/npm /usr/local/bin/npx /usr/local/bin/corepack \
           /opt/yarn* /usr/local/bin/yarn /usr/local/bin/yarnpkg
COPY --from=deps /app/node_modules ./node_modules
COPY package.json ./
COPY src ./src
USER node
EXPOSE 8080 9100
# Node runs as PID 1 and handles SIGTERM itself (src/main.js) to drain in-flight work.
CMD ["node", "src/main.js"]
