# Build context is the repository root (the image also ships ../migrations).
FROM node:20-alpine AS build
WORKDIR /app
COPY gateway/package*.json ./
RUN npm ci
COPY gateway/tsconfig*.json ./
COPY gateway/src ./src
RUN npm run build

FROM node:20-alpine AS runtime
ENV NODE_ENV=production
WORKDIR /app
COPY gateway/package*.json ./
RUN npm ci --omit=dev && npm cache clean --force
COPY --from=build /app/dist ./dist
COPY migrations ./migrations
COPY gateway/scripts/docker-entrypoint.js ./docker-entrypoint.js
USER node
EXPOSE 3000
HEALTHCHECK --interval=5s --timeout=3s --retries=20 CMD node -e "fetch('http://127.0.0.1:3000/health').then(r=>process.exit(r.ok?0:1)).catch(()=>process.exit(1))"
CMD ["node", "docker-entrypoint.js"]
